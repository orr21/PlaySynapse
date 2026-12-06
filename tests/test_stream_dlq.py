"""Tests for the stream processor dead-letter queue paths (ECS worker logic and Lambda)."""

import base64
import json
from unittest.mock import MagicMock, patch

import pytest

from stream_processor import dlq as dlq_module
from stream_processor.dlq import DeadLetterQueue, build_envelope, chunk_bodies
from stream_processor.lambda_handler import handler
from stream_processor.processor import (
    _decode_kinesis_records,
    process_batch,
    process_records,
)

TEAMS = {
    "home_full": "Boston Celtics",
    "away_full": "Miami Heat",
    "home_tri": "BOS",
    "away_tri": "MIA",
}


def _raw_event(n: int) -> dict:
    return {
        "gameId": "0022400001",
        "actionNumber": n,
        "period": 4,
        "clock": "PT01M10.00S",
        "actionType": "3pt",
        "description": f"Tatum 3PT #{n}",
        "scoreHome": 105,
        "scoreAway": 102,
    }


def _fake_sqs(fail_ids=(), raises=None) -> MagicMock:
    sqs = MagicMock()

    def send_message_batch(QueueUrl, Entries):
        if raises:
            raise raises
        failed = [{"Id": e["Id"], "Code": "x"} for e in Entries if e["Id"] in fail_ids]
        return {"Successful": [], "Failed": failed}

    sqs.send_message_batch.side_effect = send_message_batch
    return sqs


def _sent_envelopes(sqs: MagicMock) -> list:
    out = []
    for call in sqs.send_message_batch.call_args_list:
        out.extend(json.loads(e["MessageBody"]) for e in call.kwargs["Entries"])
    return out


def _dlq(sqs: MagicMock) -> DeadLetterQueue:
    return DeadLetterQueue(sqs_client=sqs, queue_url="http://sqs/dlq")


class TestEnvelope:
    def test_shape(self):
        env = build_envelope(
            reason="r",
            error="boom",
            stage="enrich",
            source="ecs",
            payload={"a": 1},
            failed_at="2026-01-01T00:00:00+00:00",
        )
        assert env == {
            "reason": "r",
            "error": "boom",
            "stage": "enrich",
            "source": "ecs",
            "failed_at": "2026-01-01T00:00:00+00:00",
            "payload": {"a": 1},
        }

    def test_failed_at_defaults_to_iso8601(self):
        env = build_envelope(reason="r", error="e", stage="decode", source="lambda", payload="x")
        assert env["failed_at"].endswith("+00:00")

    def test_oversize_payload_is_truncated_and_flagged(self):
        env = build_envelope(
            reason="r", error="e", stage="decode", source="ecs", payload="é" * 400_000
        )
        assert env["payload_truncated"] is True
        assert len(json.dumps(env).encode("utf-8")) <= dlq_module.MAX_MESSAGE_BYTES
        assert env["payload"].startswith("é")

    def test_oversize_dict_payload_becomes_truncated_json_text(self):
        env = build_envelope(
            reason="r",
            error="e",
            stage="enrich",
            source="ecs",
            payload={"blob": "x" * 300_000},
        )
        assert env["payload_truncated"] is True
        assert isinstance(env["payload"], str)
        assert len(json.dumps(env).encode("utf-8")) <= dlq_module.MAX_MESSAGE_BYTES


class TestChunking:
    def test_chunks_of_ten(self):
        chunks = chunk_bodies(["{}"] * 25)
        assert [len(c) for c in chunks] == [10, 10, 5]

    def test_chunk_splits_on_total_bytes(self):
        big = "x" * 120_000
        chunks = chunk_bodies([big, big, big])
        assert [len(c) for c in chunks] == [2, 1]

    def test_send_uses_batches_of_ten_and_reports_delivery(self):
        sqs = _fake_sqs()
        envelopes = [
            build_envelope(reason="r", error="e", stage="decode", source="ecs", payload=str(i))
            for i in range(23)
        ]
        delivered = _dlq(sqs).send(envelopes)
        assert delivered == [True] * 23
        sizes = [len(c.kwargs["Entries"]) for c in sqs.send_message_batch.call_args_list]
        assert sizes == [10, 10, 3]
        assert [e["payload"] for e in _sent_envelopes(sqs)] == [str(i) for i in range(23)]

    def test_partial_failure_flags_only_rejected_messages(self):
        sqs = _fake_sqs(fail_ids={"1"})
        envelopes = [
            build_envelope(reason="r", error="e", stage="decode", source="ecs", payload=i)
            for i in range(3)
        ]
        assert _dlq(sqs).send(envelopes) == [True, False, True]

    def test_send_never_raises(self, capsys):
        sqs = _fake_sqs(raises=RuntimeError("sqs down"))
        envelopes = [
            build_envelope(reason="r", error="e", stage="decode", source="ecs", payload=1)
        ]
        assert _dlq(sqs).send(envelopes) == [False]
        assert "DLQ" in capsys.readouterr().out

    def test_unresolvable_queue_is_reported_not_raised(self):
        sqs = MagicMock()
        sqs.get_queue_url.side_effect = RuntimeError("no such queue")
        envelopes = [
            build_envelope(reason="r", error="e", stage="decode", source="ecs", payload=1)
        ]
        with patch.dict("os.environ", {"STREAM_DLQ_URL": ""}):
            assert DeadLetterQueue(sqs_client=sqs).send(envelopes) == [False]

    def test_queue_url_resolved_by_name_when_url_unset(self):
        sqs = _fake_sqs()
        sqs.get_queue_url.return_value = {"QueueUrl": "http://sqs/by-name"}
        env = build_envelope(reason="r", error="e", stage="decode", source="ecs", payload=1)
        with patch.dict("os.environ", {"STREAM_DLQ_URL": "", "STREAM_DLQ_NAME": "my-dlq"}):
            assert DeadLetterQueue(sqs_client=sqs).send([env]) == [True]
        sqs.get_queue_url.assert_called_once_with(QueueName="my-dlq")
        assert sqs.send_message_batch.call_args.kwargs["QueueUrl"] == "http://sqs/by-name"


class TestDecodeToDlq:
    def test_bad_json_record_goes_to_dlq_and_good_ones_pass(self):
        sqs = _fake_sqs()
        records = [
            {"Data": b"{not json", "PartitionKey": "k"},
            {"Data": json.dumps({"description": "ok"}).encode(), "PartitionKey": "0022400001"},
            {"Data": b"[1, 2]", "PartitionKey": "k"},
        ]
        events = _decode_kinesis_records(records, dlq=_dlq(sqs), source="ecs")
        assert events == [{"description": "ok", "_game_id": "0022400001"}]
        envs = _sent_envelopes(sqs)
        assert [e["stage"] for e in envs] == ["decode", "decode"]
        assert envs[0]["payload"] == "{not json"
        assert envs[0]["source"] == "ecs"
        assert envs[0]["reason"] == "undecodable_record"


@patch("playsynapse.prompt.fetch_team_names", return_value=TEAMS)
class TestProcessBatchDlq:
    def test_enrichment_exception_goes_to_dlq_and_rest_is_published(self, _teams):
        sqs = _fake_sqs()
        kinesis = MagicMock()
        kinesis.put_records.return_value = {"FailedRecordCount": 0}
        events = [_raw_event(1), _raw_event(2), _raw_event(3)]
        real_enrich = __import__("playsynapse.prompt", fromlist=["enrich_event"]).enrich_event

        def flaky(raw, game_id=None, teams=None):
            if raw["actionNumber"] == 2:
                raise ValueError("bad event")
            return real_enrich(raw, game_id=game_id)

        with patch("stream_processor.processor.enrich_event", side_effect=flaky):
            result = process_batch(
                events,
                s3_client=MagicMock(),
                kinesis_client=kinesis,
                gold_stream="gold",
                bronze_bucket_name="b",
                dlq=_dlq(sqs),
                source="ecs",
            )

        assert result.published == 2
        assert result.dlq_sent == 1
        assert result.unhandled == []
        assert len(kinesis.put_records.call_args.kwargs["Records"]) == 2
        (env,) = _sent_envelopes(sqs)
        assert env["stage"] == "enrich"
        assert env["error"] == "bad event"
        assert env["payload"]["actionNumber"] == 2

    def test_archive_failure_goes_to_dlq_but_gold_is_still_published(self, _teams):
        sqs = _fake_sqs()
        s3 = MagicMock()
        s3.put_object.side_effect = RuntimeError("s3 down")
        kinesis = MagicMock()
        kinesis.put_records.return_value = {"FailedRecordCount": 0}

        result = process_batch(
            [_raw_event(1), _raw_event(2)],
            s3_client=s3,
            kinesis_client=kinesis,
            gold_stream="gold",
            bronze_bucket_name="b",
            dlq=_dlq(sqs),
            source="lambda",
        )

        assert result.published == 2
        assert result.dlq_sent == 2
        envs = _sent_envelopes(sqs)
        assert {e["stage"] for e in envs} == {"archive"}
        assert {e["source"] for e in envs} == {"lambda"}
        assert [e["payload"]["actionNumber"] for e in envs] == [1, 2]

    @patch("stream_processor.processor._sleep")
    def test_gold_records_failing_after_retries_go_to_dlq(self, _sleep, _teams):
        sqs = _fake_sqs()
        kinesis = MagicMock()
        ok = {"SequenceNumber": "1", "ShardId": "s"}
        bad = {"ErrorCode": "InternalFailure"}
        kinesis.put_records.side_effect = [
            {"FailedRecordCount": 1, "Records": [ok, bad]},
            {"FailedRecordCount": 1, "Records": [bad]},
            {"FailedRecordCount": 1, "Records": [bad]},
        ]

        result = process_batch(
            [_raw_event(1), _raw_event(2)],
            s3_client=MagicMock(),
            kinesis_client=kinesis,
            gold_stream="gold",
            bronze_bucket_name="b",
            dlq=_dlq(sqs),
        )

        assert result.published == 1
        assert result.dlq_sent == 1
        (env,) = _sent_envelopes(sqs)
        assert env["stage"] == "publish"
        assert env["payload"]["actionNumber"] == 2

    @patch("stream_processor.processor._sleep")
    def test_put_records_exception_is_retried_then_dead_lettered(self, _sleep, _teams):
        sqs = _fake_sqs()
        kinesis = MagicMock()
        kinesis.put_records.side_effect = RuntimeError("throttled")

        result = process_batch(
            [_raw_event(1)],
            s3_client=MagicMock(),
            kinesis_client=kinesis,
            gold_stream="gold",
            bronze_bucket_name="b",
            dlq=_dlq(sqs),
        )

        assert kinesis.put_records.call_count == 3
        assert result.published == 0
        assert result.dlq_sent == 1

    def test_dlq_unavailable_marks_event_unhandled_without_crashing(self, _teams):
        sqs = _fake_sqs(raises=RuntimeError("sqs down"))
        s3 = MagicMock()
        kinesis = MagicMock()
        kinesis.put_records.return_value = {"FailedRecordCount": 0}
        with patch("stream_processor.processor.enrich_event", side_effect=ValueError("bad")):
            result = process_batch(
                [_raw_event(1)],
                s3_client=s3,
                kinesis_client=kinesis,
                gold_stream="gold",
                bronze_bucket_name="b",
                dlq=_dlq(sqs),
            )
        assert result.dlq_sent == 0
        assert result.unhandled == [0]

    def test_process_records_still_returns_published_count(self, _teams):
        kinesis = MagicMock()
        kinesis.put_records.return_value = {"FailedRecordCount": 0}
        count = process_records(
            [_raw_event(1)],
            s3_client=MagicMock(),
            kinesis_client=kinesis,
            gold_stream="gold",
            bronze_bucket_name="b",
            dlq=_dlq(_fake_sqs()),
        )
        assert count == 1


def _lambda_record(payload, sequence: str, partition_key="0022400001", raw=None) -> dict:
    data = raw if raw is not None else json.dumps(payload).encode("utf-8")
    return {
        "kinesis": {
            "partitionKey": partition_key,
            "sequenceNumber": sequence,
            "data": base64.b64encode(data).decode("ascii"),
        }
    }


@patch("stream_processor.lambda_handler.make_boto3_client")
@patch("playsynapse.prompt.fetch_team_names", return_value=TEAMS)
class TestLambdaPartialBatch:
    def _clients(self, mock_client, kinesis=None):
        s3 = MagicMock()
        kinesis = kinesis or MagicMock()
        if not isinstance(kinesis.put_records.return_value, dict):
            kinesis.put_records.return_value = {"FailedRecordCount": 0}
        mock_client.side_effect = lambda svc: s3 if svc == "s3" else kinesis
        return s3, kinesis

    def test_success_returns_empty_failures(self, _teams, mock_client):
        self._clients(mock_client)
        event = {"Records": [_lambda_record(_raw_event(1), "100")]}
        assert handler(event, None, dlq=_dlq(_fake_sqs())) == {"batchItemFailures": []}

    def test_undecodable_record_is_dead_lettered_and_counts_as_handled(self, _teams, mock_client):
        s3, kinesis = self._clients(mock_client)
        sqs = _fake_sqs()
        event = {
            "Records": [
                _lambda_record(None, "100", raw=b"not json"),
                _lambda_record(_raw_event(1), "101"),
            ]
        }
        res = handler(event, None, dlq=_dlq(sqs))
        assert res == {"batchItemFailures": []}
        (env,) = _sent_envelopes(sqs)
        assert env["stage"] == "decode"
        assert env["source"] == "lambda"
        assert env["payload"] == "not json"
        kinesis.put_records.assert_called_once()

    def test_undecodable_record_with_dead_dlq_is_reported_as_failure(self, _teams, mock_client):
        self._clients(mock_client)
        sqs = _fake_sqs(raises=RuntimeError("sqs down"))
        event = {
            "Records": [
                _lambda_record(_raw_event(1), "100"),
                _lambda_record(None, "101", raw=b"not json"),
            ]
        }
        res = handler(event, None, dlq=_dlq(sqs))
        assert res == {"batchItemFailures": [{"itemIdentifier": "101"}]}

    @patch("stream_processor.processor._sleep")
    def test_gold_failure_with_dead_dlq_reports_only_that_record(
        self, _sleep, _teams, mock_client
    ):
        kinesis = MagicMock()
        ok = {"SequenceNumber": "1", "ShardId": "s"}
        bad = {"ErrorCode": "InternalFailure"}
        kinesis.put_records.side_effect = [
            {"FailedRecordCount": 1, "Records": [ok, bad, ok]},
            {"FailedRecordCount": 1, "Records": [bad]},
            {"FailedRecordCount": 1, "Records": [bad]},
        ]
        self._clients(mock_client, kinesis)
        sqs = _fake_sqs(raises=RuntimeError("sqs down"))
        event = {
            "Records": [
                _lambda_record(_raw_event(1), "100"),
                _lambda_record(_raw_event(2), "101"),
                _lambda_record(_raw_event(3), "102"),
            ]
        }
        res = handler(event, None, dlq=_dlq(sqs))
        assert res == {"batchItemFailures": [{"itemIdentifier": "101"}]}

    @patch("stream_processor.processor._sleep")
    def test_gold_failure_dead_lettered_is_not_retried(self, _sleep, _teams, mock_client):
        kinesis = MagicMock()
        kinesis.put_records.return_value = {
            "FailedRecordCount": 1,
            "Records": [{"ErrorCode": "InternalFailure"}],
        }
        self._clients(mock_client, kinesis)
        sqs = _fake_sqs()
        event = {"Records": [_lambda_record(_raw_event(1), "100")]}
        assert handler(event, None, dlq=_dlq(sqs)) == {"batchItemFailures": []}
        assert _sent_envelopes(sqs)[0]["stage"] == "publish"

    def test_invalid_base64_is_dead_lettered(self, _teams, mock_client):
        self._clients(mock_client)
        sqs = _fake_sqs()
        event = {"Records": [{"kinesis": {"sequenceNumber": "5", "data": "%%%"}}]}
        assert handler(event, None, dlq=_dlq(sqs)) == {"batchItemFailures": []}
        assert _sent_envelopes(sqs)[0]["stage"] == "decode"

    def test_empty_event_returns_no_failures(self, _teams, mock_client):
        assert handler({"Records": []}, None, dlq=_dlq(_fake_sqs())) == {"batchItemFailures": []}


def test_aws_dlq_helpers(monkeypatch):
    from playsynapse import aws

    monkeypatch.delenv("STREAM_DLQ_URL", raising=False)
    monkeypatch.delenv("STREAM_DLQ_NAME", raising=False)
    assert aws.stream_dlq_url() is None
    assert aws.stream_dlq_name() == "playsynapse-stream-dlq-local"

    sqs = MagicMock()
    sqs.get_queue_url.return_value = {"QueueUrl": "http://q"}
    assert aws.resolve_stream_dlq_url(sqs) == "http://q"
    sqs.get_queue_url.assert_called_once_with(QueueName="playsynapse-stream-dlq-local")

    monkeypatch.setenv("STREAM_DLQ_URL", "http://env-q")
    assert aws.resolve_stream_dlq_url(MagicMock()) == "http://env-q"


@pytest.mark.parametrize("stage", ["decode", "archive", "enrich", "publish"])
def test_stage_values_are_documented(stage):
    assert stage in dlq_module.STAGES
