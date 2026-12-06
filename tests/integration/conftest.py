"""
Integration-test plumbing (LocalStack).

Everything here only takes effect for tests under tests/integration/: the whole directory is
skipped cleanly when LocalStack is not reachable at AWS_ENDPOINT_URL, and the environment
(credentials, region, bucket names) is defaulted per test session, never at import time, so
the regular unit-test run is unaffected.

Provision LocalStack first (see the `integration` job in .github/workflows/ci.yml):

    terraform -chdir=terraform apply -var-file=profiles/localstack.tfvars -auto-approve
    AWS_ENDPOINT_URL=http://localhost:4566 pytest -m integration -q
"""

import gzip
import os
import sys
import uuid
from datetime import datetime
from pathlib import Path

import pytest
import requests
from _helpers import GAME_ID, PBP_FIXTURE, SEASON

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:  # plain `pytest` does not put the repo root on sys.path
    sys.path.insert(0, str(ROOT))

# What CI exports for the integration job; applied only when not already set.
ENV_DEFAULTS = {
    "AWS_ACCESS_KEY_ID": "test",
    "AWS_SECRET_ACCESS_KEY": "test",
    "AWS_DEFAULT_REGION": "us-east-1",
    "AWS_REGION": "us-east-1",
    "S3_BRONZE_BUCKET": "playsynapse-bronze-local",
    "S3_SILVER_BUCKET": "playsynapse-silver-local",
    "S3_GOLD_BUCKET": "playsynapse-gold-local",
}
REQUIRED_SERVICES = ("s3", "kinesis", "sqs")


@pytest.fixture(scope="session")
def localstack_endpoint() -> str:
    """AWS_ENDPOINT_URL of a healthy LocalStack, or skip the whole module/session."""
    endpoint = os.getenv("AWS_ENDPOINT_URL", "").strip()
    if not endpoint:
        pytest.skip("AWS_ENDPOINT_URL is not set (no LocalStack to test against)")
    try:
        resp = requests.get(f"{endpoint.rstrip('/')}/_localstack/health", timeout=3)
        resp.raise_for_status()
        services = resp.json().get("services", {})
    except (requests.RequestException, ValueError) as exc:
        pytest.skip(f"LocalStack not reachable at {endpoint}: {exc}")
    missing = [s for s in REQUIRED_SERVICES if services.get(s) not in ("running", "available")]
    if missing:
        pytest.skip(f"LocalStack at {endpoint} lacks services: {', '.join(missing)}")
    return endpoint


@pytest.fixture(scope="session", autouse=True)
def aws_env(localstack_endpoint):
    """Default the CI environment for the whole integration session (restored afterwards)."""
    with pytest.MonkeyPatch.context() as mp:
        for name, value in ENV_DEFAULTS.items():
            if not os.getenv(name):
                mp.setenv(name, value)
        # A real DLQ URL/name override from the developer's shell must not leak in.
        mp.delenv("DELTA_LOCK_TABLE", raising=False)
        yield


@pytest.fixture(scope="session")
def run_id() -> str:
    """Unique per pytest session; used to namespace everything the tests create."""
    return uuid.uuid4().hex[:12]


@pytest.fixture(scope="session")
def s3(aws_env):
    from playsynapse.aws import make_boto3_client

    return make_boto3_client("s3")


@pytest.fixture(scope="session")
def kinesis(aws_env):
    from playsynapse.aws import make_boto3_client

    return make_boto3_client("kinesis")


@pytest.fixture(scope="session")
def sqs(aws_env):
    from playsynapse.aws import make_boto3_client

    return make_boto3_client("sqs")


@pytest.fixture(scope="session")
def pbp_raw_bytes() -> bytes:
    """Raw NBA CDN play-by-play JSON of the fixture game (bytes, as stored in Bronze)."""
    if not PBP_FIXTURE.exists():
        pytest.skip(f"fixture {PBP_FIXTURE} not found (run tests/fixtures/fetch_fixtures.py)")
    with gzip.open(PBP_FIXTURE, "rb") as fh:
        return fh.read()


def delete_prefix(s3_client, bucket: str, prefix: str) -> None:
    """Deletes every object under bucket/prefix (best effort cleanup)."""
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3_client.delete_objects(Bucket=bucket, Delete={"Objects": keys})


@pytest.fixture(scope="session")
def lakehouse(s3, run_id, pbp_raw_bytes):
    """
    Runs the batch pipeline for the fixture game against LocalStack S3 and yields what was
    written: Bronze object, Silver + Gold Delta tables (under a per-run prefix) and the
    in-memory Silver/Gold frames. Everything is removed on teardown.
    """
    from playsynapse.aws import bronze_bucket, gold_bucket, s3_storage_options, silver_bucket
    from playsynapse.pbp import aggregate_gold, parse_pbp_game, put_bronze, write_gold, write_silver

    storage = s3_storage_options()
    ingested_at = datetime(1999, 1, 1)  # distinctive Bronze key; never collides with real data
    silver_prefix = f"it/{run_id}/nba/pbp/"
    gold_prefix = f"it/{run_id}/nba/pbp/"
    silver_table = f"s3://{silver_bucket()}/{silver_prefix}"
    gold_table = f"s3://{gold_bucket()}/{gold_prefix}"

    silver = parse_pbp_game(GAME_ID, SEASON, pbp_raw_bytes)
    assert silver is not None
    gold = aggregate_gold(silver)

    bronze_key = put_bronze(s3, GAME_ID, ingested_at, pbp_raw_bytes)
    write_silver(silver, storage_options=storage, table_uri=silver_table)
    write_gold(gold, storage_options=storage, table_uri=gold_table)

    try:
        yield {
            "storage": storage,
            "bronze_key": bronze_key,
            "silver_table": silver_table,
            "gold_table": gold_table,
            "silver": silver,
            "gold": gold,
        }
    finally:
        s3.delete_object(Bucket=bronze_bucket(), Key=bronze_key)
        delete_prefix(s3, silver_bucket(), silver_prefix)
        delete_prefix(s3, gold_bucket(), gold_prefix)
