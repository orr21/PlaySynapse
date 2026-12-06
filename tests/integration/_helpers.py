"""Small Kinesis / SQS helpers shared by the integration tests."""

import time
from pathlib import Path
from typing import Any, Callable, Dict, List

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures"
PBP_FIXTURE = FIXTURES / "playbyplay_0022300650.json.gz"
GAME_ID = "0022300650"
SEASON = "2023-24"


def read_stream(
    kinesis_client: Any,
    stream: str,
    predicate: Callable[[bytes], bool],
    *,
    expect: int = 1,
    timeout: float = 20.0,
) -> List[bytes]:
    """
    Reads ``stream`` from TRIM_HORIZON on every shard and returns the record payloads that
    satisfy ``predicate``; polls until ``expect`` matches were found or ``timeout`` elapsed.
    Filtering by a per-run marker keeps earlier runs' records from interfering.
    """
    deadline = time.monotonic() + timeout
    found: List[bytes] = []
    while True:
        found = []
        for shard in kinesis_client.list_shards(StreamName=stream)["Shards"]:
            iterator = kinesis_client.get_shard_iterator(
                StreamName=stream, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
            )["ShardIterator"]
            while iterator:
                resp = kinesis_client.get_records(ShardIterator=iterator, Limit=1000)
                found.extend(r["Data"] for r in resp["Records"] if predicate(r["Data"]))
                iterator = resp.get("NextShardIterator")
                if not resp["Records"] and resp.get("MillisBehindLatest", 0) == 0:
                    break
        if len(found) >= expect or time.monotonic() >= deadline:
            return found
        time.sleep(0.5)


def peek_queue(
    sqs_client: Any,
    queue_url: str,
    predicate: Callable[[str], bool],
    *,
    expect: int = 1,
    timeout: float = 15.0,
) -> List[Dict[str, Any]]:
    """
    Returns the queue messages whose body satisfies ``predicate`` without hiding them
    (VisibilityTimeout=0), polling until ``expect`` matches were seen or ``timeout`` elapsed.
    """
    deadline = time.monotonic() + timeout
    matches: Dict[str, Dict[str, Any]] = {}
    while True:
        resp = sqs_client.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1, VisibilityTimeout=0
        )
        for msg in resp.get("Messages", []):
            if predicate(msg["Body"]):
                matches[msg["MessageId"]] = msg
        if len(matches) >= expect or time.monotonic() >= deadline:
            return list(matches.values())
