"""
Kinesis Stream Processor (ECS Fargate worker & shared Lambda processing logic).

Consumes raw NBA play-by-play events from the raw Kinesis Data Stream
('nba-live-events'), archives them as JSONL in Amazon S3 (Bronze layer),
enriches them with team metadata and GenAI commentator prompts, and publishes
the enriched events to the gold Kinesis Data Stream ('nba-gold-events').
"""

import json
import os
import signal
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from botocore.exceptions import ClientError

from playsynapse.aws import (
    bronze_bucket,
    kinesis_gold_stream,
    kinesis_raw_stream,
    make_boto3_client,
)
from playsynapse.prompt import enrich_event

KINESIS_PUT_RECORDS_MAX = 500
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "1.0"))
RETRY_BACKOFF_SECONDS = float(os.getenv("RETRY_BACKOFF_SECONDS", "5.0"))


def archive_to_bronze(
    s3_client: Any,
    raw_events: List[Dict[str, Any]],
    bucket: Optional[str] = None,
) -> Optional[str]:
    """
    Archives a batch of raw streaming events to S3 Bronze as a JSONL object.
    Returns the S3 object key written, or None if raw_events is empty.
    """
    if not raw_events:
        return None

    now = datetime.now(timezone.utc)
    partition = now.strftime("year=%Y/month=%m/day=%d")
    file_name = now.strftime("%H%M%S_%f.jsonl")
    key = f"nba/streaming/pbp/{partition}/{file_name}"
    body = "\n".join(json.dumps(event) for event in raw_events)

    s3_client.put_object(
        Bucket=bucket or bronze_bucket(),
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    return key


def process_records(
    raw_events: List[Dict[str, Any]],
    s3_client: Any,
    kinesis_client: Any,
    gold_stream: Optional[str] = None,
    bronze_bucket_name: Optional[str] = None,
) -> int:
    """
    Archives raw events to Bronze S3, enriches each event, and publishes
    enriched events to the gold Kinesis stream.

    Returns:
        int: Number of enriched events published to gold_stream.
    """
    if not raw_events:
        return 0

    archive_to_bronze(s3_client, raw_events, bucket=bronze_bucket_name)

    enriched_events: List[Dict[str, Any]] = []
    for raw in raw_events:
        if not isinstance(raw, dict):
            continue
        # Partition/source wrappers may include _game_id or gameId/game_id.
        game_id = raw.get("gameId") or raw.get("game_id") or raw.get("_game_id")
        ev = enrich_event(raw, game_id=str(game_id) if game_id else None)
        if ev is not None:
            enriched_events.append(ev)

    if not enriched_events:
        return 0

    target_stream = gold_stream or kinesis_gold_stream()
    published = 0
    for i in range(0, len(enriched_events), KINESIS_PUT_RECORDS_MAX):
        batch = enriched_events[i : i + KINESIS_PUT_RECORDS_MAX]
        records = [
            {
                "Data": json.dumps(ev).encode("utf-8"),
                "PartitionKey": str(ev["game_id"]),
            }
            for ev in batch
        ]
        response = kinesis_client.put_records(StreamName=target_stream, Records=records)
        failed = response.get("FailedRecordCount", 0)
        published += len(batch) - failed
        if failed:
            print(f"⚠️ Kinesis put_records had {failed}/{len(batch)} failures", flush=True)

    return published


def _decode_kinesis_records(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Parses Kinesis GetRecords payloads into event dicts, injecting PartitionKey if needed."""
    events: List[Dict[str, Any]] = []
    for rec in records:
        raw_bytes = rec.get("Data")
        if raw_bytes is None:
            continue
        if isinstance(raw_bytes, (bytes, bytearray)):
            text = raw_bytes.decode("utf-8", errors="replace")
        else:
            text = str(raw_bytes)
        try:
            payload = json.loads(text)
        except ValueError:
            continue
        if isinstance(payload, dict):
            if "gameId" not in payload and "game_id" not in payload and rec.get("PartitionKey"):
                payload["_game_id"] = rec["PartitionKey"]
            events.append(payload)
    return events


def _is_error_code(exc: ClientError, *codes: str) -> bool:
    code = exc.response.get("Error", {}).get("Code", "")
    return code in codes


def run_worker(stop_event: Optional[threading.Event] = None) -> None:
    """
    Long-running Kinesis consumer loop for ECS Fargate / Docker.

    Polls all shards of KINESIS_RAW_STREAM, archives raw events to Bronze S3,
    and forwards enriched events to KINESIS_GOLD_STREAM.
    """
    stop_event = stop_event or threading.Event()
    raw_stream = kinesis_raw_stream()
    gold_stream = kinesis_gold_stream()

    s3_client = make_boto3_client("s3")
    kinesis_client = make_boto3_client("kinesis")

    shard_iterators: Dict[str, str] = {}
    print(
        f"🚀 Stream processor started: {raw_stream} -> {gold_stream} "
        f"(Bronze bucket: {bronze_bucket()})",
        flush=True,
    )

    while not stop_event.is_set():
        try:
            if not shard_iterators:
                resp = kinesis_client.list_shards(StreamName=raw_stream)
                shards = resp.get("Shards", [])
                for shard in shards:
                    shard_id = shard["ShardId"]
                    it_resp = kinesis_client.get_shard_iterator(
                        StreamName=raw_stream,
                        ShardId=shard_id,
                        ShardIteratorType="LATEST",
                    )
                    shard_iterators[shard_id] = it_resp["ShardIterator"]
                if not shard_iterators:
                    stop_event.wait(RETRY_BACKOFF_SECONDS)
                    continue
                print(
                    f"✅ Connected to Kinesis '{raw_stream}' ({len(shard_iterators)} shard(s))",
                    flush=True,
                )

            had_records = False
            for shard_id in list(shard_iterators.keys()):
                if stop_event.is_set():
                    break
                iterator = shard_iterators.get(shard_id)
                if not iterator:
                    continue
                try:
                    resp = kinesis_client.get_records(ShardIterator=iterator, Limit=100)
                except ClientError as exc:
                    if _is_error_code(exc, "ExpiredIteratorException"):
                        print(f"🔄 Refreshing expired iterator for {shard_id}", flush=True)
                        it_resp = kinesis_client.get_shard_iterator(
                            StreamName=raw_stream,
                            ShardId=shard_id,
                            ShardIteratorType="LATEST",
                        )
                        shard_iterators[shard_id] = it_resp["ShardIterator"]
                        continue
                    raise

                next_it = resp.get("NextShardIterator")
                if next_it:
                    shard_iterators[shard_id] = next_it
                else:
                    shard_iterators.pop(shard_id, None)

                events = _decode_kinesis_records(resp.get("Records", []))
                if events:
                    had_records = True
                    published = process_records(
                        events,
                        s3_client=s3_client,
                        kinesis_client=kinesis_client,
                        gold_stream=gold_stream,
                    )
                    print(
                        f"📦 Processed {len(events)} raw -> {published} gold event(s)",
                        flush=True,
                    )

            if not had_records:
                stop_event.wait(POLL_INTERVAL_SECONDS)

        except ClientError as exc:
            if _is_error_code(exc, "ResourceNotFoundException"):
                print(
                    f"⏳ Waiting for Kinesis stream '{raw_stream}' to exist...",
                    flush=True,
                )
            else:
                print(f"❌ Kinesis error: {exc}", flush=True)
            shard_iterators.clear()
            stop_event.wait(RETRY_BACKOFF_SECONDS)
        except Exception as exc:
            print(f"❌ Stream processor error: {exc}", flush=True)
            shard_iterators.clear()
            stop_event.wait(RETRY_BACKOFF_SECONDS)

    print("🛑 Stream processor stopped.", flush=True)


def main() -> None:
    stop_event = threading.Event()

    def _handle_signal(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    run_worker(stop_event=stop_event)


if __name__ == "__main__":
    main()
