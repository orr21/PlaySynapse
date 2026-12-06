"""Dead-letter queue on LocalStack SQS: failures are dead-lettered, then re-driven."""

import importlib.util
import json
from pathlib import Path

import pytest
from _helpers import peek_queue, read_stream

from playsynapse.aws import bronze_bucket, kinesis_raw_stream, resolve_stream_dlq_url
from stream_processor.dlq import DeadLetterQueue
from stream_processor.processor import _decode_kinesis_records, process_batch

pytestmark = pytest.mark.integration

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "redrive_dlq.py"
_spec = importlib.util.spec_from_file_location("redrive_dlq", SCRIPT)
redrive_dlq = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(redrive_dlq)


@pytest.fixture
def dlq_url(sqs):
    """The (Terraform-provisioned) DLQ, emptied before and after the test."""
    url = resolve_stream_dlq_url(sqs)
    sqs.purge_queue(QueueUrl=url)
    yield url
    sqs.purge_queue(QueueUrl=url)


@pytest.fixture
def clean_bronze(s3, run_id):
    """process_batch archives even the events it dead-letters; remove this run's objects."""
    yield
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bronze_bucket(), Prefix="nba/streaming/pbp/"
    )
    for page in pages:
        for obj in page.get("Contents", []):
            body = s3.get_object(Bucket=bronze_bucket(), Key=obj["Key"])["Body"].read()
            if run_id.encode() in body:
                s3.delete_object(Bucket=bronze_bucket(), Key=obj["Key"])


def test_failures_are_dead_lettered_then_redriven(
    s3, kinesis, sqs, dlq_url, clean_bronze, run_id, monkeypatch
):
    bad_game = f"IT-BAD-{run_id}"
    marker = f"IT-DLQ-{run_id}"

    # Enrichment fails (for real, inside enrich_event) only for the poisoned game.
    def fake_team_names(game_id):
        if game_id == bad_game:
            raise RuntimeError("team lookup exploded")
        return {"home_full": "Home", "away_full": "Away"}

    monkeypatch.setattr("playsynapse.prompt.fetch_team_names", fake_team_names)

    # 1. Undecodable record, as it would come out of Kinesis GetRecords.
    dlq = DeadLetterQueue()
    garbage = f"this is not json {{{marker}".encode()
    decoded = _decode_kinesis_records([{"Data": garbage, "PartitionKey": "pk"}], dlq=dlq)
    assert decoded == []

    # 2. Enrichment failure for an otherwise valid event.
    event = {"gameId": bad_game, "actionNumber": 7, "description": "Jump Shot", "tag": marker}
    result = process_batch([event], s3_client=s3, kinesis_client=kinesis, dlq=dlq)
    assert (result.published, result.dlq_sent, result.unhandled) == (0, 1, [])

    # 3. Both envelopes are in the queue.
    msgs = peek_queue(sqs, dlq_url, lambda body: marker in body, expect=2)
    envelopes = {m["MessageId"]: json.loads(m["Body"]) for m in msgs}
    assert len(envelopes) == 2
    by_stage = {e["stage"]: e for e in envelopes.values()}
    assert by_stage["decode"]["reason"] == "undecodable_record"
    assert by_stage["decode"]["payload"] == garbage.decode()
    assert by_stage["enrich"]["reason"] == "enrichment_failed"
    assert "team lookup exploded" in by_stage["enrich"]["error"]
    assert by_stage["enrich"]["payload"] == event

    # 4. Re-drive: the valid payload goes back to the raw stream, the garbage stays.
    stats = redrive_dlq.redrive(
        sqs, kinesis, dlq_url, kinesis_raw_stream(), max_messages=10, wait_seconds=1, log=lambda *_: None
    )
    assert (stats.received, stats.redriven, stats.skipped, stats.failed) == (2, 1, 1, 0)

    redriven = read_stream(kinesis, kinesis_raw_stream(), lambda d: marker.encode() in d)
    assert [json.loads(d) for d in redriven] == [event]

    # 5. The re-driven message is deleted; the skipped one is still queued (it is only
    #    hidden for the visibility timeout used by redrive's receive).
    assert peek_queue(sqs, dlq_url, lambda body: '"stage": "enrich"' in body, expect=1, timeout=3) == []
    attrs = sqs.get_queue_attributes(
        QueueUrl=dlq_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    assert int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"]) == 1
