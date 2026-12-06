"""
Pure boto3 helpers for inspecting S3, Kinesis, SQS, DynamoDB, and IAM resources.
Kept free of Streamlit imports so every helper can be unit-tested cleanly.
"""

import json
import os
from typing import Any, Dict, List, Optional

import boto3


def aws_region() -> str:
    """Returns the configured AWS region."""
    return os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"


def aws_endpoint_url() -> Optional[str]:
    """Returns AWS_ENDPOINT_URL when set (e.g. LocalStack), or None on real AWS."""
    val = os.getenv("AWS_ENDPOINT_URL", "").strip()
    return val or None


def make_client(service_name: str, endpoint_url: Optional[str] = None) -> Any:
    """Creates a boto3 client respecting AWS_ENDPOINT_URL and optional static credentials."""
    kwargs: Dict[str, Any] = {"region_name": aws_region()}
    resolved_endpoint = endpoint_url if endpoint_url is not None else aws_endpoint_url()
    if resolved_endpoint:
        kwargs["endpoint_url"] = resolved_endpoint

    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if access_key and secret_key:
        kwargs["aws_access_key_id"] = access_key
        kwargs["aws_secret_access_key"] = secret_key

    session_token = os.getenv("AWS_SESSION_TOKEN", "").strip()
    if session_token:
        kwargs["aws_session_token"] = session_token

    return boto3.client(service_name, **kwargs)


# --------------------------------------------------------------------------
# S3 Lakehouse
# --------------------------------------------------------------------------
def list_buckets(s3_client: Any) -> List[Dict[str, Any]]:
    """Lists S3 buckets with creation timestamps."""
    resp = s3_client.list_buckets()
    buckets = []
    for b in resp.get("Buckets", []):
        created = b.get("CreationDate")
        buckets.append(
            {
                "name": b["Name"],
                "created_at": created.isoformat() if hasattr(created, "isoformat") else str(created or ""),
            }
        )
    return sorted(buckets, key=lambda x: x["name"])


def list_objects(
    s3_client: Any, bucket: str, prefix: str = "", max_keys: int = 200
) -> List[Dict[str, Any]]:
    """Lists objects in an S3 bucket matching prefix."""
    kwargs: Dict[str, Any] = {"Bucket": bucket, "MaxKeys": max_keys}
    if prefix:
        kwargs["Prefix"] = prefix
    resp = s3_client.list_objects_v2(**kwargs)
    items = []
    for obj in resp.get("Contents", []):
        lm = obj.get("LastModified")
        items.append(
            {
                "key": obj["Key"],
                "size_bytes": int(obj.get("Size", 0)),
                "last_modified": lm.isoformat() if hasattr(lm, "isoformat") else str(lm or ""),
            }
        )
    return items


def list_prefix(
    s3_client: Any, bucket: str, prefix: str = "", max_keys: int = 500
) -> Dict[str, List[Any]]:
    """Lists one folder level (Delimiter='/'): child prefixes and objects directly under ``prefix``."""
    kwargs: Dict[str, Any] = {"Bucket": bucket, "Delimiter": "/", "MaxKeys": max_keys}
    if prefix:
        kwargs["Prefix"] = prefix
    resp = s3_client.list_objects_v2(**kwargs)
    folders = [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
    files = []
    for obj in resp.get("Contents", []):
        if obj["Key"] == prefix:
            continue
        lm = obj.get("LastModified")
        files.append(
            {
                "key": obj["Key"],
                "size_bytes": int(obj.get("Size", 0)),
                "last_modified": lm if hasattr(lm, "isoformat") else None,
            }
        )
    return {"folders": folders, "files": files}


def bucket_stats(s3_client: Any, bucket: str, max_objects: int = 5000) -> Dict[str, Any]:
    """Counts objects and total bytes in a bucket (capped at ``max_objects``)."""
    count = 0
    total = 0
    token = None
    truncated = False
    while True:
        kwargs: Dict[str, Any] = {"Bucket": bucket, "MaxKeys": 1000}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3_client.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            count += 1
            total += int(obj.get("Size", 0))
        if count >= max_objects and resp.get("IsTruncated"):
            truncated = True
            break
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return {"objects": count, "size_bytes": total, "truncated": truncated}


def medallion_layer(bucket_name: str) -> str:
    """Maps a bucket name to its Medallion layer (bronze/silver/gold/other)."""
    lowered = bucket_name.lower()
    for layer in ("bronze", "silver", "gold"):
        if layer in lowered:
            return layer
    return "other"


def humanize_bytes(num: float) -> str:
    """Formats a byte count like '1.5 MiB'."""
    value = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(value) < 1024 or unit == "TiB":
            return f"{int(value)} B" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} TiB"


def preview_object(
    s3_client: Any, bucket: str, key: str, max_bytes: int = 65536
) -> Dict[str, Any]:
    """
    Fetches and formats an S3 object preview.
    Pretty-prints JSON/JSONL and handles binary files (e.g. Parquet) gracefully.
    """
    resp = s3_client.get_object(Bucket=bucket, Key=key)
    raw = resp["Body"].read(max_bytes + 1)
    truncated = len(raw) > max_bytes
    sample = raw[:max_bytes]
    content_length = int(resp.get("ContentLength") or len(sample))

    if key.lower().endswith(".parquet"):
        return {
            "is_binary": True,
            "truncated": truncated,
            "size_bytes": content_length,
            "preview": f"<Binary Parquet file ({content_length:,} bytes) — query via Delta/Polars in NBA Dashboard>",
        }

    try:
        text = sample.decode("utf-8")
    except UnicodeDecodeError:
        return {
            "is_binary": True,
            "truncated": truncated,
            "size_bytes": content_length,
            "preview": f"<Binary object ({content_length:,} bytes): preview unavailable>",
        }

    formatted = text
    lower_key = key.lower()
    if lower_key.endswith(".json") and not truncated:
        try:
            formatted = json.dumps(json.loads(text), indent=2, ensure_ascii=False)
        except ValueError:
            pass
    elif lower_key.endswith(".jsonl") or lower_key.endswith(".ndjson"):
        pretty_lines = []
        for line in text.splitlines()[:25]:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                pretty_lines.append(
                    json.dumps(json.loads(stripped), indent=2, ensure_ascii=False)
                )
            except ValueError:
                pretty_lines.append(stripped)
        if pretty_lines:
            formatted = "\n---\n".join(pretty_lines)

    return {
        "is_binary": False,
        "truncated": truncated,
        "size_bytes": content_length,
        "preview": formatted,
    }


# --------------------------------------------------------------------------
# Amazon Kinesis Data Streams
# --------------------------------------------------------------------------
def list_streams(kinesis_client: Any) -> List[Dict[str, Any]]:
    """Lists Kinesis Data Streams and their shard counts."""
    resp = kinesis_client.list_streams()
    streams = []
    for name in resp.get("StreamNames", []):
        shard_count = None
        status = "UNKNOWN"
        retention_hours = None
        try:
            summary = kinesis_client.describe_stream_summary(StreamName=name).get(
                "StreamDescriptionSummary", {}
            )
            shard_count = summary.get("OpenShardCount")
            status = summary.get("StreamStatus", "ACTIVE")
            retention_hours = summary.get("RetentionPeriodHours")
        except Exception:
            pass
        streams.append(
            {
                "name": name,
                "status": status,
                "open_shards": shard_count,
                "retention_hours": retention_hours,
            }
        )
    return streams


def peek_stream_records(
    kinesis_client: Any, stream_name: str, limit: int = 25, max_pages: int = 5
) -> List[Dict[str, Any]]:
    """
    Peeks at records in a Kinesis stream starting from TRIM_HORIZON across shards
    and returns the most recent ``limit`` decoded records.
    """
    shards = kinesis_client.list_shards(StreamName=stream_name).get("Shards", [])
    collected: List[Dict[str, Any]] = []

    for shard in shards:
        shard_id = shard["ShardId"]
        iterator = kinesis_client.get_shard_iterator(
            StreamName=stream_name,
            ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON",
        ).get("ShardIterator")

        for _ in range(max_pages):
            if not iterator:
                break
            resp = kinesis_client.get_records(ShardIterator=iterator, Limit=100)
            records = resp.get("Records", [])
            for rec in records:
                raw_data = rec.get("Data", b"")
                text = (
                    raw_data.decode("utf-8", errors="replace")
                    if isinstance(raw_data, (bytes, bytearray))
                    else str(raw_data)
                )
                try:
                    decoded: Any = json.loads(text)
                except ValueError:
                    decoded = text
                arrived = rec.get("ApproximateArrivalTimestamp")
                collected.append(
                    {
                        "shard_id": shard_id,
                        "sequence_number": rec.get("SequenceNumber", ""),
                        "partition_key": rec.get("PartitionKey", ""),
                        "arrival_time": arrived.isoformat() if hasattr(arrived, "isoformat") else str(arrived or ""),
                        "payload": decoded,
                    }
                )
            iterator = resp.get("NextShardIterator")
            if not records or resp.get("MillisBehindLatest", 0) == 0:
                break

    return collected[-limit:][::-1]


# --------------------------------------------------------------------------
# Amazon SQS (incl. the stream dead-letter queue)
# --------------------------------------------------------------------------
def list_queues(sqs_client: Any) -> List[Dict[str, Any]]:
    """Lists SQS queues with approximate visible / in-flight / delayed message counts."""
    urls = sqs_client.list_queues().get("QueueUrls", []) or []
    queues = []
    for url in urls:
        attrs: Dict[str, Any] = {}
        try:
            attrs = sqs_client.get_queue_attributes(
                QueueUrl=url, AttributeNames=["All"]
            ).get("Attributes", {})
        except Exception:
            pass

        def _count(key: str, attrs: Dict[str, Any] = attrs) -> int:
            try:
                return int(attrs.get(key, 0))
            except (TypeError, ValueError):
                return 0

        queues.append(
            {
                "name": url.rstrip("/").rsplit("/", 1)[-1],
                "url": url,
                "visible": _count("ApproximateNumberOfMessages"),
                "in_flight": _count("ApproximateNumberOfMessagesNotVisible"),
                "delayed": _count("ApproximateNumberOfMessagesDelayed"),
            }
        )
    return sorted(queues, key=lambda q: q["name"])


def peek_queue_messages(
    sqs_client: Any, queue_url: str, max_messages: int = 10
) -> List[Dict[str, Any]]:
    """
    Non-destructively reads up to ``max_messages`` (<=10) messages: each received
    message is immediately made visible again via change_message_visibility(0).
    JSON bodies are parsed; DLQ envelope fields are lifted to the top level.
    """
    resp = sqs_client.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=max(1, min(int(max_messages), 10)),
        VisibilityTimeout=1,
        WaitTimeSeconds=0,
        AttributeNames=["All"],
    )
    out: List[Dict[str, Any]] = []
    for msg in resp.get("Messages", []):
        handle = msg.get("ReceiptHandle")
        if handle:
            try:
                sqs_client.change_message_visibility(
                    QueueUrl=queue_url, ReceiptHandle=handle, VisibilityTimeout=0
                )
            except Exception:
                pass
        body_raw = msg.get("Body", "")
        try:
            body: Any = json.loads(body_raw)
        except (TypeError, ValueError):
            body = body_raw
        envelope = body if isinstance(body, dict) else {}
        out.append(
            {
                "message_id": msg.get("MessageId", ""),
                "reason": envelope.get("reason"),
                "stage": envelope.get("stage"),
                "source": envelope.get("source"),
                "failed_at": envelope.get("failed_at"),
                "payload": envelope.get("payload", body),
                "body": body,
            }
        )
    return out


# --------------------------------------------------------------------------
# Amazon DynamoDB
# --------------------------------------------------------------------------
def list_tables(ddb_client: Any) -> List[str]:
    """Lists DynamoDB table names."""
    return sorted(ddb_client.list_tables().get("TableNames", []))


def scan_table(ddb_client: Any, table_name: str, limit: int = 50) -> Dict[str, Any]:
    """Describes and scans up to ``limit`` items from a DynamoDB table."""
    desc = ddb_client.describe_table(TableName=table_name).get("Table", {})
    scan_resp = ddb_client.scan(TableName=table_name, Limit=limit)
    return {
        "table_name": table_name,
        "status": desc.get("TableStatus", "UNKNOWN"),
        "item_count": desc.get("ItemCount", len(scan_resp.get("Items", []))),
        "key_schema": desc.get("KeySchema", []),
        "items": scan_resp.get("Items", []),
    }


# --------------------------------------------------------------------------
# AWS IAM
# --------------------------------------------------------------------------
def list_roles(iam_client: Any) -> List[Dict[str, Any]]:
    """Lists IAM roles along with their inline policy documents."""
    roles_out: List[Dict[str, Any]] = []
    for role in iam_client.list_roles().get("Roles", []):
        role_name = role["RoleName"]
        inline_policies: Dict[str, Any] = {}
        try:
            policy_names = iam_client.list_role_policies(RoleName=role_name).get(
                "PolicyNames", []
            )
            for pname in policy_names:
                p_resp = iam_client.get_role_policy(
                    RoleName=role_name, PolicyName=pname
                )
                inline_policies[pname] = p_resp.get("PolicyDocument", {})
        except Exception:
            pass
        roles_out.append(
            {
                "role_name": role_name,
                "arn": role.get("Arn", ""),
                "inline_policies": inline_policies,
            }
        )
    return sorted(roles_out, key=lambda r: r["role_name"])
