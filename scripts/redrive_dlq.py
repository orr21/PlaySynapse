#!/usr/bin/env python3
"""
Re-drive dead-lettered stream events back into the raw Kinesis stream.

Reads messages from the stream processor DLQ (SQS, long polling), re-puts each envelope's
``payload`` (the original raw event) to the raw Kinesis stream and deletes the message on
success. Messages that cannot be re-driven (truncated or non-object payloads, failed puts)
are left in the queue.

Examples:
    python scripts/redrive_dlq.py --dry-run
    python scripts/redrive_dlq.py --max 500 --stream nba-live-events
"""

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from playsynapse.aws import (  # noqa: E402
    kinesis_raw_stream,
    make_boto3_client,
    resolve_stream_dlq_url,
)

SQS_MAX_RECEIVE = 10


@dataclass
class RedriveStats:
    received: int = 0
    redriven: int = 0
    skipped: int = 0
    failed: int = 0


def extract_payload(body: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Returns (payload, None) for a re-drivable DLQ message body, else (None, reason)."""
    try:
        envelope = json.loads(body)
    except ValueError:
        return None, "message body is not JSON"
    if not isinstance(envelope, dict) or "payload" not in envelope:
        return None, "not a DLQ envelope (no payload)"
    if envelope.get("payload_truncated"):
        return None, "payload was truncated"
    payload = envelope["payload"]
    if isinstance(payload, str):
        # Undecodable records carry raw text; it is only usable if it is a JSON object.
        try:
            payload = json.loads(payload)
        except ValueError:
            return None, "payload is not valid JSON"
    if not isinstance(payload, dict):
        return None, "payload is not a JSON object"
    return payload, None


def to_kinesis_record(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Builds a Kinesis put_records entry for a raw event payload."""
    key = payload.get("gameId") or payload.get("game_id") or payload.get("_game_id") or "redrive"
    return {"Data": json.dumps(payload).encode("utf-8"), "PartitionKey": str(key)}


def redrive(
    sqs_client: Any,
    kinesis_client: Any,
    queue_url: str,
    stream: str,
    max_messages: int = 100,
    dry_run: bool = False,
    wait_seconds: int = 5,
    log: Any = print,
) -> RedriveStats:
    """Moves up to ``max_messages`` DLQ messages to the raw Kinesis stream."""
    stats = RedriveStats()
    while stats.received < max_messages:
        resp = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=min(SQS_MAX_RECEIVE, max_messages - stats.received),
            WaitTimeSeconds=wait_seconds,
        )
        messages: List[Dict[str, Any]] = resp.get("Messages") or []
        if not messages:
            break
        stats.received += len(messages)

        ready: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []  # (message, record)
        for msg in messages:
            payload, reason = extract_payload(msg.get("Body", ""))
            if payload is None:
                stats.skipped += 1
                log(f"skip {msg.get('MessageId')}: {reason}")
                continue
            ready.append((msg, to_kinesis_record(payload)))

        if not ready:
            continue
        if dry_run:
            stats.redriven += len(ready)
            for msg, _ in ready:
                log(f"[dry-run] would re-drive {msg.get('MessageId')} -> {stream}")
            continue

        put = kinesis_client.put_records(StreamName=stream, Records=[r for _, r in ready])
        results = put.get("Records") or [{}] * len(ready)
        to_delete = []
        for (msg, _), res in zip(ready, results, strict=False):
            if res.get("ErrorCode"):
                stats.failed += 1
                log(f"put failed for {msg.get('MessageId')}: {res.get('ErrorCode')}")
            else:
                to_delete.append(
                    {"Id": msg["MessageId"], "ReceiptHandle": msg["ReceiptHandle"]}
                )
        if to_delete:
            sqs_client.delete_message_batch(QueueUrl=queue_url, Entries=to_delete)
            stats.redriven += len(to_delete)
    return stats


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--stream", default=None, help="raw Kinesis stream (default: $KINESIS_RAW_STREAM)")
    parser.add_argument("--queue-url", default=None, help="DLQ URL (default: $STREAM_DLQ_URL or lookup by $STREAM_DLQ_NAME)")
    parser.add_argument("--max", dest="max_messages", type=int, default=100, help="max messages to process (default 100)")
    parser.add_argument("--wait-seconds", type=int, default=5, help="SQS long-poll wait (default 5)")
    parser.add_argument("--dry-run", action="store_true", help="show what would be re-driven; nothing is put or deleted")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    stream = args.stream or kinesis_raw_stream()
    sqs = make_boto3_client("sqs")
    queue_url = args.queue_url or resolve_stream_dlq_url(sqs)
    kinesis = make_boto3_client("kinesis")

    print(f"Re-driving {queue_url} -> {stream} (max {args.max_messages}, dry-run={args.dry_run})")
    stats = redrive(
        sqs,
        kinesis,
        queue_url,
        stream,
        max_messages=args.max_messages,
        dry_run=args.dry_run,
        wait_seconds=args.wait_seconds,
    )
    print(
        f"received={stats.received} redriven={stats.redriven} "
        f"skipped={stats.skipped} failed={stats.failed}"
    )
    return 1 if stats.failed else 0


if __name__ == "__main__":
    sys.exit(main())
