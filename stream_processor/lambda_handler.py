"""
AWS Lambda entrypoint for Kinesis Event Source Mapping.

Decodes base64-encoded Kinesis records from the Lambda event payload and
delegates to ``stream_processor.processor.process_records``.
"""

import base64
import json
from typing import Any, Dict, List

from playsynapse.aws import kinesis_gold_stream, make_boto3_client
from stream_processor.processor import process_records


def _decode_lambda_records(event: Dict[str, Any]) -> List[Dict[str, Any]]:
    raw_events: List[Dict[str, Any]] = []
    for record in event.get("Records", []):
        kinesis_meta = record.get("kinesis", {})
        encoded = kinesis_meta.get("data")
        if not encoded:
            continue
        try:
            decoded_bytes = base64.b64decode(encoded)
            payload = json.loads(decoded_bytes.decode("utf-8"))
        except (ValueError, TypeError):
            continue
        if isinstance(payload, dict):
            partition_key = kinesis_meta.get("partitionKey")
            if "gameId" not in payload and "game_id" not in payload and partition_key:
                payload["_game_id"] = partition_key
            raw_events.append(payload)
    return raw_events


def handler(event: Dict[str, Any], context: Any = None) -> Dict[str, int]:
    """AWS Lambda handler triggered by Kinesis Data Streams."""
    raw_events = _decode_lambda_records(event)
    if not raw_events:
        return {"received": 0, "published": 0}

    s3_client = make_boto3_client("s3")
    kinesis_client = make_boto3_client("kinesis")
    published = process_records(
        raw_events,
        s3_client=s3_client,
        kinesis_client=kinesis_client,
        gold_stream=kinesis_gold_stream(),
    )
    return {"received": len(raw_events), "published": published}
