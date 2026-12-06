"""Streaming path: raw Kinesis -> stream processor -> Bronze JSONL + gold Kinesis."""

import gzip
import json
from datetime import datetime, timedelta, timezone

import pytest
from _helpers import PBP_FIXTURE, read_stream

from playsynapse.aws import bronze_bucket, kinesis_gold_stream, kinesis_raw_stream
from stream_processor.processor import _decode_kinesis_records, process_batch

pytestmark = pytest.mark.integration

N_EVENTS = 5
FAKE_TEAMS = {"home_full": "Los Angeles Lakers", "away_full": "Denver Nuggets"}


@pytest.fixture
def no_network(monkeypatch):
    """The processor must never reach cdn.nba.com from a test."""
    monkeypatch.setattr("playsynapse.prompt.fetch_team_names", lambda game_id: FAKE_TEAMS)


@pytest.fixture
def stream_game_id(run_id) -> str:
    return f"IT-STREAM-{run_id}"


@pytest.fixture
def raw_actions(stream_game_id):
    with gzip.open(PBP_FIXTURE, "rt", encoding="utf-8") as fh:
        actions = json.load(fh)["game"]["actions"]
    chosen = [a for a in actions if a.get("description")][:N_EVENTS]
    assert len(chosen) == N_EVENTS
    return [{**a, "gameId": stream_game_id} for a in chosen]


def _recent_bronze_objects(s3, since):
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bronze_bucket(), Prefix="nba/streaming/pbp/"
    )
    return [o["Key"] for page in pages for o in page.get("Contents", []) if o["LastModified"] >= since]


def test_raw_events_are_archived_enriched_and_published(
    s3, kinesis, no_network, raw_actions, stream_game_id
):
    marker = stream_game_id.encode()
    since = datetime.now(timezone.utc) - timedelta(minutes=5)

    # 1. Producer side: raw actions land on the raw stream.
    put = kinesis.put_records(
        StreamName=kinesis_raw_stream(),
        Records=[
            {"Data": json.dumps(a).encode(), "PartitionKey": stream_game_id} for a in raw_actions
        ],
    )
    assert put["FailedRecordCount"] == 0

    # 2. Consumer side: read them back and run the processor with real clients.
    records = [
        {"Data": data, "PartitionKey": stream_game_id}
        for data in read_stream(
            kinesis, kinesis_raw_stream(), lambda d: marker in d, expect=N_EVENTS
        )
    ]
    events = _decode_kinesis_records(records)
    assert len(events) == N_EVENTS

    result = process_batch(events, s3_client=s3, kinesis_client=kinesis)
    assert result.published == N_EVENTS
    assert result.dlq_sent == 0
    assert result.unhandled == []

    # 3. Bronze: a JSONL object with the raw events.
    archived = []
    for key in _recent_bronze_objects(s3, since):
        body = s3.get_object(Bucket=bronze_bucket(), Key=key)["Body"].read().decode()
        if stream_game_id in body:
            archived.append((key, [json.loads(line) for line in body.splitlines()]))
    try:
        assert len(archived) == 1
        key, lines = archived[0]
        assert key.endswith(".jsonl")
        assert [line["actionNumber"] for line in lines] == [a["actionNumber"] for a in raw_actions]
    finally:
        for key, _ in archived:
            s3.delete_object(Bucket=bronze_bucket(), Key=key)

    # 4. Gold stream: enriched events for this game only.
    gold = [
        json.loads(d)
        for d in read_stream(
            kinesis, kinesis_gold_stream(), lambda d: marker in d, expect=N_EVENTS
        )
    ]
    assert len(gold) == N_EVENTS
    assert {e["game_id"] for e in gold} == {stream_game_id}
    assert {e["game_name"] for e in gold} == {"Los Angeles Lakers vs Denver Nuggets"}
    assert sorted(e["description"] for e in gold) == sorted(a["description"] for a in raw_actions)
    assert all(e["ai_input"] and e["ingestion_time"] for e in gold)
