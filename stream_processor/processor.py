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
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from botocore.exceptions import ClientError

from playsynapse.aws import (
    bronze_bucket,
    kinesis_gold_stream,
    kinesis_raw_stream,
    make_boto3_client,
)
from playsynapse.prompt import enrich_event
from stream_processor.dlq import DeadLetterQueue, build_envelope

KINESIS_PUT_RECORDS_MAX = 500
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "1.0"))
RETRY_BACKOFF_SECONDS = float(os.getenv("RETRY_BACKOFF_SECONDS", "5.0"))
PUT_RECORDS_MAX_ATTEMPTS = 3
PUT_RECORDS_BASE_DELAY_SECONDS = 0.2


def _sleep(seconds: float) -> None:
    """Indirection over time.sleep so tests can patch it."""
    time.sleep(seconds)


def _put_records_detailed(
    kinesis_client: Any,
    stream_name: str,
    records: List[Dict[str, Any]],
) -> Tuple[int, List[Dict[str, Any]]]:
    """
    Calls Kinesis put_records and retries only the entries that failed
    (per-record ErrorCode, or every entry when the whole call raises), up to
    PUT_RECORDS_MAX_ATTEMPTS attempts with exponential backoff (0.2s, 0.4s, ...).

    Returns (published_count, records_still_failing); the failing records are the same
    dict objects that were passed in.
    """
    pending = records
    published = 0
    for attempt in range(1, PUT_RECORDS_MAX_ATTEMPTS + 1):
        try:
            response = kinesis_client.put_records(StreamName=stream_name, Records=pending)
        except Exception as exc:
            print(f"⚠️ Kinesis put_records call failed (attempt {attempt}): {exc}", flush=True)
            failed = pending
        else:
            failed_count = response.get("FailedRecordCount", 0)
            if not failed_count:
                return published + len(pending), []

            results = response.get("Records") or []
            failed = [
                rec
                for rec, res in zip(pending, results, strict=False)
                if res.get("ErrorCode")
            ]
            if not failed:
                # FailedRecordCount without per-record detail: cannot tell which to retry.
                failed = pending[-failed_count:] if failed_count < len(pending) else pending
            published += len(pending) - len(failed)

        if attempt == PUT_RECORDS_MAX_ATTEMPTS:
            print(
                f"❌ Kinesis put_records gave up on {len(failed)}/{len(records)} record(s) "
                f"after {attempt} attempts",
                flush=True,
            )
            return published, failed
        print(
            f"⚠️ Kinesis put_records had {len(failed)}/{len(pending)} failures "
            f"(attempt {attempt}/{PUT_RECORDS_MAX_ATTEMPTS}); retrying",
            flush=True,
        )
        _sleep(PUT_RECORDS_BASE_DELAY_SECONDS * (2 ** (attempt - 1)))
        pending = failed
    return published, []


def _put_records_with_retry(
    kinesis_client: Any,
    stream_name: str,
    records: List[Dict[str, Any]],
) -> int:
    """Like _put_records_detailed but returns only the number of records published."""
    return _put_records_detailed(kinesis_client, stream_name, records)[0]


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


@dataclass
class BatchResult:
    """Outcome of process_batch.

    published: enriched events delivered to the gold stream.
    dlq_sent: DLQ messages delivered.
    unhandled: indexes (into the input list) of events that failed AND could not be
        dead-lettered; callers that can retry (Lambda) should report them as failures.
    """

    published: int = 0
    dlq_sent: int = 0
    unhandled: List[int] = field(default_factory=list)


@dataclass
class _Failure:
    index: int
    stage: str
    reason: str
    error: str


def _game_id_of(raw: Dict[str, Any]) -> Optional[str]:
    # Partition/source wrappers may include _game_id or gameId/game_id.
    game_id = raw.get("gameId") or raw.get("game_id") or raw.get("_game_id")
    return str(game_id) if game_id else None


def process_batch(
    raw_events: List[Dict[str, Any]],
    s3_client: Any,
    kinesis_client: Any,
    gold_stream: Optional[str] = None,
    bronze_bucket_name: Optional[str] = None,
    dlq: Optional[DeadLetterQueue] = None,
    source: str = "ecs",
) -> BatchResult:
    """
    Archives raw events to Bronze S3, enriches each event, and publishes enriched events
    to the gold Kinesis stream. Anything that cannot be handled is sent to the DLQ:

    - archive failure: every event of the batch is dead-lettered (stage "archive") but
      enrichment/publishing still proceeds;
    - enrichment exception: only that event is dead-lettered (stage "enrich");
    - gold records still failing after retries: dead-lettered (stage "publish").
    """
    result = BatchResult()
    if not raw_events:
        return result

    dlq = dlq or DeadLetterQueue()
    failures: List[_Failure] = []

    try:
        archive_to_bronze(s3_client, raw_events, bucket=bronze_bucket_name)
    except Exception as exc:
        print(f"❌ Bronze archive failed for {len(raw_events)} event(s): {exc}", flush=True)
        failures.extend(
            _Failure(i, "archive", "bronze_archive_failed", str(exc))
            for i in range(len(raw_events))
        )

    enriched: List[Tuple[int, Dict[str, Any]]] = []
    for index, raw in enumerate(raw_events):
        if not isinstance(raw, dict):
            failures.append(_Failure(index, "enrich", "not_a_json_object", type(raw).__name__))
            continue
        try:
            ev = enrich_event(raw, game_id=_game_id_of(raw))
        except Exception as exc:
            print(f"❌ Enrichment failed for event #{index}: {exc}", flush=True)
            failures.append(_Failure(index, "enrich", "enrichment_failed", str(exc)))
            continue
        if ev is not None:
            enriched.append((index, ev))

    if enriched:
        target_stream = gold_stream or kinesis_gold_stream()
        for i in range(0, len(enriched), KINESIS_PUT_RECORDS_MAX):
            chunk = enriched[i : i + KINESIS_PUT_RECORDS_MAX]
            records: List[Dict[str, Any]] = []
            owner: Dict[int, int] = {}  # id(record) -> raw event index
            for index, ev in chunk:
                try:
                    record = {
                        "Data": json.dumps(ev).encode("utf-8"),
                        "PartitionKey": str(ev["game_id"]),
                    }
                except Exception as exc:
                    failures.append(_Failure(index, "publish", "gold_record_invalid", str(exc)))
                    continue
                owner[id(record)] = index
                records.append(record)
            if not records:
                continue
            published, failed_records = _put_records_detailed(
                kinesis_client, target_stream, records
            )
            result.published += published
            failures.extend(
                _Failure(
                    owner[id(rec)],
                    "publish",
                    "gold_publish_failed",
                    "Kinesis put_records failed after retries",
                )
                for rec in failed_records
            )

    if failures:
        _dead_letter(failures, raw_events, dlq, source, result)
    return result


def _dead_letter(
    failures: List[_Failure],
    raw_events: List[Dict[str, Any]],
    dlq: DeadLetterQueue,
    source: str,
    result: BatchResult,
) -> None:
    envelopes = [
        build_envelope(
            reason=f.reason,
            error=f.error,
            stage=f.stage,
            source=source,
            payload=raw_events[f.index],
        )
        for f in failures
    ]
    delivered = dlq.send(envelopes)
    unhandled = set()
    for failure, ok in zip(failures, delivered, strict=True):
        if ok:
            result.dlq_sent += 1
        else:
            unhandled.add(failure.index)
    result.unhandled = sorted(unhandled)
    if unhandled:
        print(
            f"🚨 {len(unhandled)} event(s) failed and could NOT be dead-lettered",
            flush=True,
        )


def process_records(
    raw_events: List[Dict[str, Any]],
    s3_client: Any,
    kinesis_client: Any,
    gold_stream: Optional[str] = None,
    bronze_bucket_name: Optional[str] = None,
    dlq: Optional[DeadLetterQueue] = None,
    source: str = "ecs",
) -> int:
    """
    Archives, enriches and publishes a batch (see process_batch).

    Returns:
        int: Number of enriched events published to gold_stream.
    """
    return process_batch(
        raw_events,
        s3_client=s3_client,
        kinesis_client=kinesis_client,
        gold_stream=gold_stream,
        bronze_bucket_name=bronze_bucket_name,
        dlq=dlq,
        source=source,
    ).published


class DecodeError(ValueError):
    """A Kinesis record payload that is not a JSON object."""


def parse_event_bytes(data: Any, partition_key: Optional[str] = None) -> Dict[str, Any]:
    """
    Parses raw record bytes/text into an event dict, injecting the partition key as
    ``_game_id`` when the payload carries no game id. Raises DecodeError otherwise.
    """
    if data is None or data == b"" or data == "":
        raise DecodeError("empty record")
    if isinstance(data, (bytes, bytearray)):
        text = bytes(data).decode("utf-8", errors="replace")
    else:
        text = str(data)
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise DecodeError(f"invalid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise DecodeError(f"payload is {type(payload).__name__}, expected a JSON object")
    if "gameId" not in payload and "game_id" not in payload and partition_key:
        payload["_game_id"] = partition_key
    return payload


def raw_text_of(data: Any) -> str:
    """Best-effort text of a raw record, for DLQ envelopes."""
    if data is None:
        return ""
    if isinstance(data, (bytes, bytearray)):
        return bytes(data).decode("utf-8", errors="replace")
    return str(data)


def _decode_kinesis_records(
    records: List[Dict[str, Any]],
    dlq: Optional[DeadLetterQueue] = None,
    source: str = "ecs",
) -> List[Dict[str, Any]]:
    """
    Parses Kinesis GetRecords payloads into event dicts. Undecodable records are sent
    to the DLQ (when given) instead of being silently dropped.
    """
    events: List[Dict[str, Any]] = []
    envelopes: List[Dict[str, Any]] = []
    for rec in records:
        data = rec.get("Data")
        try:
            events.append(parse_event_bytes(data, rec.get("PartitionKey")))
        except DecodeError as exc:
            print(f"⚠️ Undecodable Kinesis record: {exc}", flush=True)
            envelopes.append(
                build_envelope(
                    reason="undecodable_record",
                    error=str(exc),
                    stage="decode",
                    source=source,
                    payload=raw_text_of(data),
                )
            )
    if envelopes and dlq is not None:
        dlq.send(envelopes)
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
    dlq = DeadLetterQueue()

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

                events = _decode_kinesis_records(resp.get("Records", []), dlq=dlq, source="ecs")
                if events:
                    had_records = True
                    result = process_batch(
                        events,
                        s3_client=s3_client,
                        kinesis_client=kinesis_client,
                        gold_stream=gold_stream,
                        dlq=dlq,
                        source="ecs",
                    )
                    print(
                        f"📦 Processed {len(events)} raw -> {result.published} gold event(s), "
                        f"{result.dlq_sent} dead-lettered",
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
