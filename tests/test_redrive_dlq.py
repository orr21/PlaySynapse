"""Tests for scripts/redrive_dlq.py (pure functions + redrive loop with fakes)."""

import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "redrive_dlq.py"
_spec = importlib.util.spec_from_file_location("redrive_dlq", SCRIPT)
redrive_dlq = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(redrive_dlq)


def _msg(n: int, payload, **extra) -> dict:
    envelope = {"reason": "r", "error": "e", "stage": "enrich", "source": "ecs", "payload": payload}
    envelope.update(extra)
    return {
        "MessageId": f"m{n}",
        "ReceiptHandle": f"rh{n}",
        "Body": json.dumps(envelope),
    }


class TestExtractPayload:
    def test_dict_payload(self):
        payload, reason = redrive_dlq.extract_payload(_msg(1, {"gameId": "1"})["Body"])
        assert payload == {"gameId": "1"}
        assert reason is None

    def test_json_text_payload_is_parsed(self):
        body = _msg(1, json.dumps({"gameId": "1"}))["Body"]
        assert redrive_dlq.extract_payload(body)[0] == {"gameId": "1"}

    def test_rejects_truncated_garbage_and_foreign_messages(self):
        assert redrive_dlq.extract_payload(_msg(1, "x", payload_truncated=True)["Body"])[0] is None
        assert redrive_dlq.extract_payload(_msg(1, "{not json")["Body"])[0] is None
        assert redrive_dlq.extract_payload(_msg(1, [1, 2])["Body"])[0] is None
        assert redrive_dlq.extract_payload("not json")[0] is None
        # Lambda on-failure destination records have no payload key.
        assert redrive_dlq.extract_payload(json.dumps({"requestContext": {}}))[0] is None


class TestToKinesisRecord:
    def test_partition_key_prefers_game_id(self):
        rec = redrive_dlq.to_kinesis_record({"gameId": "0022400001", "a": 1})
        assert rec["PartitionKey"] == "0022400001"
        assert json.loads(rec["Data"]) == {"gameId": "0022400001", "a": 1}

    def test_partition_key_fallbacks(self):
        assert redrive_dlq.to_kinesis_record({"_game_id": "g"})["PartitionKey"] == "g"
        assert redrive_dlq.to_kinesis_record({})["PartitionKey"] == "redrive"


class TestRedrive:
    def _run(self, batches, put_results=None, **kwargs):
        sqs = MagicMock()
        sqs.receive_message.side_effect = [{"Messages": b} for b in batches] + [{}]
        kinesis = MagicMock()
        if put_results is not None:
            kinesis.put_records.side_effect = put_results
        else:
            kinesis.put_records.side_effect = lambda StreamName, Records: {
                "FailedRecordCount": 0,
                "Records": [{"SequenceNumber": "1"} for _ in Records],
            }
        stats = redrive_dlq.redrive(
            sqs, kinesis, "q-url", "raw-stream", log=lambda *_: None, **kwargs
        )
        return stats, sqs, kinesis

    def test_puts_payloads_and_deletes_messages(self):
        stats, sqs, kinesis = self._run([[_msg(1, {"gameId": "1"}), _msg(2, {"gameId": "2"})]])
        assert (stats.received, stats.redriven, stats.skipped, stats.failed) == (2, 2, 0, 0)
        kinesis.put_records.assert_called_once()
        assert kinesis.put_records.call_args.kwargs["StreamName"] == "raw-stream"
        deleted = sqs.delete_message_batch.call_args.kwargs["Entries"]
        assert [d["Id"] for d in deleted] == ["m1", "m2"]

    def test_failed_put_keeps_message_in_queue(self):
        put = [
            {
                "FailedRecordCount": 1,
                "Records": [{"SequenceNumber": "1"}, {"ErrorCode": "InternalFailure"}],
            }
        ]
        stats, sqs, _ = self._run([[_msg(1, {"gameId": "1"}), _msg(2, {"gameId": "2"})]], put)
        assert (stats.redriven, stats.failed) == (1, 1)
        assert [d["Id"] for d in sqs.delete_message_batch.call_args.kwargs["Entries"]] == ["m1"]

    def test_skips_unusable_messages_without_deleting(self):
        stats, sqs, kinesis = self._run([[_msg(1, "not json {")]])
        assert (stats.skipped, stats.redriven) == (1, 0)
        kinesis.put_records.assert_not_called()
        sqs.delete_message_batch.assert_not_called()

    def test_dry_run_does_not_touch_kinesis_or_queue(self):
        stats, sqs, kinesis = self._run([[_msg(1, {"gameId": "1"})]], dry_run=True)
        assert stats.redriven == 1
        kinesis.put_records.assert_not_called()
        sqs.delete_message_batch.assert_not_called()

    def test_max_limits_messages_received(self):
        batches = [[_msg(i, {"gameId": "1"}) for i in range(10)], [_msg(99, {"gameId": "1"})]]
        stats, sqs, _ = self._run(batches, max_messages=3)
        # The fake ignores MaxNumberOfMessages; what matters is it was requested and we stopped.
        assert sqs.receive_message.call_args_list[0].kwargs["MaxNumberOfMessages"] == 3
        assert sqs.receive_message.call_count == 1
