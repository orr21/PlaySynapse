"""
AWS Lambda entrypoint for Kinesis Event Source Mapping.

Decodes base64-encoded Kinesis records from the Lambda event payload and delegates to
``stream_processor.processor.process_batch``. The handler returns a Kinesis partial batch
response (``batchItemFailures``) so that, with ``ReportBatchItemFailures`` enabled on the
event source mapping, only records that could not be handled are retried. Records that
were sent to the dead-letter queue count as handled.
"""

import base64
import binascii
from typing import Any, Dict, List, Optional, Tuple

from playsynapse.aws import kinesis_gold_stream, make_boto3_client
from stream_processor.dlq import DeadLetterQueue, build_envelope
from stream_processor.processor import DecodeError, parse_event_bytes, process_batch


def _decode_lambda_records(
    event: Dict[str, Any],
    dlq: Optional[DeadLetterQueue] = None,
) -> Tuple[List[Dict[str, Any]], List[Optional[str]], List[Optional[str]]]:
    """
    Decodes the Lambda Kinesis event.

    Returns (events, sequence_numbers, failed_sequence_numbers):
    - events / sequence_numbers are parallel lists for the successfully decoded records;
    - failed_sequence_numbers lists undecodable records that could not be dead-lettered
      (they must be reported back to Lambda for retry).
    Undecodable records are sent to the DLQ (stage "decode") when one is given.
    """
    raw_events: List[Dict[str, Any]] = []
    sequence_numbers: List[Optional[str]] = []
    bad_sequence: List[Optional[str]] = []
    envelopes: List[Dict[str, Any]] = []

    for record in event.get("Records", []):
        kinesis_meta = record.get("kinesis", {})
        sequence = kinesis_meta.get("sequenceNumber")
        encoded = kinesis_meta.get("data")
        try:
            if not encoded:
                raise DecodeError("empty record")
            try:
                decoded_bytes = base64.b64decode(encoded, validate=True)
            except (binascii.Error, ValueError, TypeError) as exc:
                raise DecodeError(f"invalid base64: {exc}") from exc
            payload = parse_event_bytes(decoded_bytes, kinesis_meta.get("partitionKey"))
        except DecodeError as exc:
            print(f"⚠️ Undecodable Kinesis record ({sequence}): {exc}", flush=True)
            bad_sequence.append(sequence)
            envelopes.append(
                build_envelope(
                    reason="undecodable_record",
                    error=str(exc),
                    stage="decode",
                    source="lambda",
                    payload=_text_for_envelope(encoded),
                )
            )
            continue
        raw_events.append(payload)
        sequence_numbers.append(sequence)

    failed_sequence: List[Optional[str]] = list(bad_sequence)
    if envelopes:
        delivered = (dlq or DeadLetterQueue()).send(envelopes)
        failed_sequence = [seq for seq, ok in zip(bad_sequence, delivered, strict=True) if not ok]
    return raw_events, sequence_numbers, failed_sequence


def _text_for_envelope(encoded: Any) -> str:
    """Decoded text of a base64 record when possible, else the raw value."""
    if not encoded:
        return ""
    try:
        return base64.b64decode(encoded).decode("utf-8", errors="replace")
    except (binascii.Error, ValueError, TypeError):
        return str(encoded)


def _ordered(sequence_numbers: List[str]) -> List[str]:
    """De-duplicates sequence numbers and orders them numerically (they are big integers)."""
    unique = set(sequence_numbers)
    try:
        return sorted(unique, key=int)
    except ValueError:
        return sorted(unique)


def handler(
    event: Dict[str, Any],
    context: Any = None,
    *,
    dlq: Optional[DeadLetterQueue] = None,
) -> Dict[str, List[Dict[str, str]]]:
    """AWS Lambda handler triggered by Kinesis Data Streams (partial batch response)."""
    dlq = dlq or DeadLetterQueue()
    total = len(event.get("Records", []))
    raw_events, sequence_numbers, failed_sequence = _decode_lambda_records(event, dlq=dlq)
    failed_ids: List[str] = [s for s in failed_sequence if s]

    published = 0
    dlq_sent = 0
    if raw_events:
        s3_client = make_boto3_client("s3")
        kinesis_client = make_boto3_client("kinesis")
        result = process_batch(
            raw_events,
            s3_client=s3_client,
            kinesis_client=kinesis_client,
            gold_stream=kinesis_gold_stream(),
            dlq=dlq,
            source="lambda",
        )
        published = result.published
        dlq_sent = result.dlq_sent
        failed_ids.extend(
            sequence_numbers[i] for i in result.unhandled if sequence_numbers[i]
        )

    print(
        f"📦 Lambda batch: received={total} decoded={len(raw_events)} published={published} "
        f"dlq={dlq_sent} retry={len(failed_ids)}",
        flush=True,
    )
    return {"batchItemFailures": [{"itemIdentifier": seq} for seq in _ordered(failed_ids)]}
