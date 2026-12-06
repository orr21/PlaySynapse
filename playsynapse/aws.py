"""
AWS and LocalStack configuration helpers.

When AWS_ENDPOINT_URL is set (e.g. http://localstack:4566 or http://localhost:4566),
clients and Delta Lake storage_options target that S3-compatible/Kinesis endpoint.
When AWS_ENDPOINT_URL is unset/empty, boto3 and delta-rs use standard AWS endpoints
and IAM credential chains (plus DynamoDB locking when DELTA_LOCK_TABLE is set).
"""

import os
from typing import Any, Dict, Optional

DEFAULT_AWS_REGION = "us-east-1"
DEFAULT_BRONZE_BUCKET = "playsynapse-bronze-local"
DEFAULT_SILVER_BUCKET = "playsynapse-silver-local"
DEFAULT_GOLD_BUCKET = "playsynapse-gold-local"
DEFAULT_KINESIS_RAW_STREAM = "nba-live-events"
DEFAULT_KINESIS_GOLD_STREAM = "nba-gold-events"
DEFAULT_STREAM_DLQ_NAME = "playsynapse-stream-dlq-local"


def aws_region() -> str:
    """Returns the configured AWS region."""
    return os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or DEFAULT_AWS_REGION


def aws_endpoint_url() -> Optional[str]:
    """Returns the custom AWS endpoint URL (e.g. LocalStack), or None on real AWS."""
    val = os.getenv("AWS_ENDPOINT_URL", "").strip()
    return val or None


def bronze_bucket() -> str:
    """Returns the configured S3 Bronze bucket name."""
    return os.getenv("S3_BRONZE_BUCKET", DEFAULT_BRONZE_BUCKET).strip() or DEFAULT_BRONZE_BUCKET


def silver_bucket() -> str:
    """Returns the configured S3 Silver bucket name."""
    return os.getenv("S3_SILVER_BUCKET", DEFAULT_SILVER_BUCKET).strip() or DEFAULT_SILVER_BUCKET


def gold_bucket() -> str:
    """Returns the configured S3 Gold bucket name."""
    return os.getenv("S3_GOLD_BUCKET", DEFAULT_GOLD_BUCKET).strip() or DEFAULT_GOLD_BUCKET


def silver_uri(subpath: str = "nba/pbp/") -> str:
    """Builds an s3:// URI in the Silver bucket."""
    clean = subpath.lstrip("/")
    return f"s3://{silver_bucket()}/{clean}"


def gold_uri(subpath: str = "nba/pbp/") -> str:
    """Builds an s3:// URI in the Gold bucket."""
    clean = subpath.lstrip("/")
    return f"s3://{gold_bucket()}/{clean}"


def kinesis_raw_stream() -> str:
    """Returns the raw Kinesis Data Stream name."""
    return os.getenv("KINESIS_RAW_STREAM", DEFAULT_KINESIS_RAW_STREAM).strip() or DEFAULT_KINESIS_RAW_STREAM


def kinesis_gold_stream() -> str:
    """Returns the enriched gold Kinesis Data Stream name."""
    return os.getenv("KINESIS_GOLD_STREAM", DEFAULT_KINESIS_GOLD_STREAM).strip() or DEFAULT_KINESIS_GOLD_STREAM


def stream_dlq_url() -> Optional[str]:
    """Returns the stream processor dead-letter SQS queue URL, or None when not configured."""
    val = os.getenv("STREAM_DLQ_URL", "").strip()
    return val or None


def stream_dlq_name() -> str:
    """Returns the stream processor dead-letter SQS queue name."""
    return os.getenv("STREAM_DLQ_NAME", DEFAULT_STREAM_DLQ_NAME).strip() or DEFAULT_STREAM_DLQ_NAME


def resolve_stream_dlq_url(sqs_client: Any) -> str:
    """
    Returns the dead-letter queue URL: STREAM_DLQ_URL when set, otherwise it is looked up
    from STREAM_DLQ_NAME with sqs.get_queue_url (raises the botocore ClientError when the
    queue does not exist).
    """
    url = stream_dlq_url()
    if url:
        return url
    return sqs_client.get_queue_url(QueueName=stream_dlq_name())["QueueUrl"]


def s3_storage_options() -> Dict[str, str]:
    """
    Returns Delta Lake / Polars storage_options for Amazon S3 or LocalStack S3.
    """
    opts: Dict[str, str] = {
        "AWS_REGION": aws_region(),
    }

    endpoint = aws_endpoint_url()
    if endpoint:
        opts["AWS_ENDPOINT_URL"] = endpoint
        if endpoint.startswith("http://"):
            opts["AWS_ALLOW_HTTP"] = "true"
        opts["AWS_S3_ALLOW_UNSAFE_RENAME"] = "true"

    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if access_key and secret_key:
        opts["AWS_ACCESS_KEY_ID"] = access_key
        opts["AWS_SECRET_ACCESS_KEY"] = secret_key

    session_token = os.getenv("AWS_SESSION_TOKEN", "").strip()
    if session_token:
        opts["AWS_SESSION_TOKEN"] = session_token

    lock_table = os.getenv("DELTA_LOCK_TABLE", "").strip()
    if lock_table:
        opts["AWS_S3_LOCKING_PROVIDER"] = "dynamodb"
        opts["DELTA_DYNAMO_TABLE_NAME"] = lock_table

    return opts


def make_boto3_client(service_name: str, endpoint_url: Optional[str] = None) -> Any:
    """
    Creates a boto3 client that targets LocalStack when AWS_ENDPOINT_URL (or explicit
    endpoint_url) is set, and falls back to default AWS IAM credential resolution
    otherwise.
    """
    import boto3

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
