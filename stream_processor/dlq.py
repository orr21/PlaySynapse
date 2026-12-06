"""
Dead-letter queue (Amazon SQS) support for the stream processor.

Events that cannot be handled (undecodable records, enrichment errors, failed Bronze
archives, gold records that Kinesis kept rejecting) are wrapped in a JSON envelope and sent
to an SQS queue so they can be inspected and re-driven (``scripts/redrive_dlq.py``).

Sending to the DLQ never raises: if the queue is unavailable the failure is logged loudly
and the caller is told which envelopes were NOT delivered.
"""

import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from playsynapse.aws import make_boto3_client, resolve_stream_dlq_url

SQS_BATCH_MAX_ENTRIES = 10
# SQS hard limit is 256 KiB (262144 bytes) per message AND per SendMessageBatch call.
SQS_BATCH_MAX_BYTES = 256 * 1024 - 2048
MAX_MESSAGE_BYTES = 250_000

STAGES = ("decode", "archive", "enrich", "publish")


def _size(text: str) -> int:
    return len(text.encode("utf-8"))


def build_envelope(
    *,
    reason: str,
    error: str,
    stage: str,
    source: str,
    payload: Any,
    failed_at: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Builds the DLQ message envelope. ``payload`` is the original event (dict) or raw text.
    When the serialized envelope would exceed MAX_MESSAGE_BYTES the payload is replaced by
    a truncated JSON string and ``payload_truncated`` is set to true.
    """
    envelope: Dict[str, Any] = {
        "reason": reason,
        "error": error,
        "stage": stage,
        "source": source,
        "failed_at": failed_at or datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }
    if _size(json.dumps(envelope, default=str)) <= MAX_MESSAGE_BYTES:
        return envelope

    text = payload if isinstance(payload, str) else json.dumps(payload, default=str)
    envelope["payload_truncated"] = True
    envelope["payload"] = ""
    overhead = _size(json.dumps(envelope, default=str))
    keep = max(0, MAX_MESSAGE_BYTES - overhead)
    # Escaping can expand characters in JSON, so shrink until the envelope fits.
    while True:
        envelope["payload"] = text[:keep]
        if keep == 0 or _size(json.dumps(envelope, default=str)) <= MAX_MESSAGE_BYTES:
            return envelope
        keep = int(keep * 0.8)


def chunk_bodies(bodies: List[str]) -> List[List[str]]:
    """Splits message bodies into SendMessageBatch chunks (<=10 entries, <=~256 KiB total)."""
    chunks: List[List[str]] = []
    current: List[str] = []
    current_bytes = 0
    for body in bodies:
        size = _size(body)
        if current and (
            len(current) >= SQS_BATCH_MAX_ENTRIES or current_bytes + size > SQS_BATCH_MAX_BYTES
        ):
            chunks.append(current)
            current, current_bytes = [], 0
        current.append(body)
        current_bytes += size
    if current:
        chunks.append(current)
    return chunks


class DeadLetterQueue:
    """
    Thin, failure-tolerant wrapper over the SQS dead-letter queue.

    ``sqs_client`` and ``queue_url`` are injectable for tests; otherwise the client is
    created lazily with ``make_boto3_client('sqs')`` and the URL resolved from
    STREAM_DLQ_URL / STREAM_DLQ_NAME the first time a message must be sent.
    """

    def __init__(self, sqs_client: Any = None, queue_url: Optional[str] = None) -> None:
        self._sqs = sqs_client
        self._queue_url = queue_url

    def _ensure_ready(self) -> bool:
        try:
            if self._sqs is None:
                self._sqs = make_boto3_client("sqs")
            if self._queue_url is None:
                self._queue_url = resolve_stream_dlq_url(self._sqs)
            return True
        except Exception as exc:
            print(f"🚨 DLQ unavailable (cannot resolve queue): {exc}", flush=True)
            return False

    def send(self, envelopes: List[Dict[str, Any]]) -> List[bool]:
        """
        Sends envelopes with send_message_batch (chunks of 10). Returns one flag per
        envelope (True = delivered). Never raises.
        """
        if not envelopes:
            return []
        delivered = [False] * len(envelopes)

        if not self._ensure_ready():
            print(
                f"🚨 DLQ unavailable: {len(envelopes)} failed event(s) NOT dead-lettered",
                flush=True,
            )
            return delivered

        bodies = [json.dumps(env, default=str) for env in envelopes]
        offset = 0
        for chunk in chunk_bodies(bodies):
            entries = [{"Id": str(i), "MessageBody": body} for i, body in enumerate(chunk)]
            try:
                resp = self._sqs.send_message_batch(QueueUrl=self._queue_url, Entries=entries)
                failed_ids = {f.get("Id") for f in (resp.get("Failed") or [])}
                for i in range(len(chunk)):
                    delivered[offset + i] = str(i) not in failed_ids
                if failed_ids:
                    print(
                        f"🚨 DLQ rejected {len(failed_ids)}/{len(chunk)} message(s) in a batch",
                        flush=True,
                    )
            except Exception as exc:
                print(
                    f"🚨 DLQ send_message_batch failed for {len(chunk)} message(s): {exc}",
                    flush=True,
                )
            offset += len(chunk)
        return delivered
