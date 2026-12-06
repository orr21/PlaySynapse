"""Unit tests for aws_console.explorer and syntax check for aws_console/app.py."""

import ast
import io
import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

from aws_console.explorer import (
    list_buckets,
    list_objects,
    list_roles,
    list_streams,
    list_tables,
    peek_stream_records,
    preview_object,
    scan_table,
)


class TestAwsConsoleExplorer(unittest.TestCase):
    def test_app_parses_cleanly(self):
        app_path = Path(__file__).resolve().parents[1] / "aws_console" / "app.py"
        tree = ast.parse(app_path.read_text(encoding="utf-8"), filename=str(app_path))
        self.assertIsInstance(tree, ast.Module)

    def test_list_buckets_and_objects(self):
        s3 = MagicMock()
        s3.list_buckets.return_value = {
            "Buckets": [
                {"Name": "playsynapse-silver-local", "CreationDate": datetime(2026, 1, 1, tzinfo=timezone.utc)},
                {"Name": "playsynapse-bronze-local", "CreationDate": datetime(2026, 1, 1, tzinfo=timezone.utc)},
            ]
        }
        buckets = list_buckets(s3)
        self.assertEqual([b["name"] for b in buckets], ["playsynapse-bronze-local", "playsynapse-silver-local"])

        s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "nba/pbp/game.json", "Size": 123, "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc)}
            ]
        }
        objs = list_objects(s3, "playsynapse-bronze-local", prefix="nba/")
        self.assertEqual(len(objs), 1)
        self.assertEqual(objs[0]["key"], "nba/pbp/game.json")
        self.assertEqual(objs[0]["size_bytes"], 123)

    def test_preview_object_json_and_parquet(self):
        s3 = MagicMock()
        s3.get_object.return_value = {
            "ContentLength": 14,
            "Body": io.BytesIO(b'{"a":1,"b":2}'),
        }
        res = preview_object(s3, "bronze", "sample.json")
        self.assertFalse(res["is_binary"])
        self.assertIn('"a": 1', res["preview"])

        s3.get_object.return_value = {
            "ContentLength": 4096,
            "Body": io.BytesIO(b"PAR1\x00\x01"),
        }
        pq = preview_object(s3, "gold", "part-000.parquet")
        self.assertTrue(pq["is_binary"])
        self.assertIn("Parquet", pq["preview"])

    def test_list_streams_and_peek_records(self):
        kinesis = MagicMock()
        kinesis.list_streams.return_value = {"StreamNames": ["nba-live-events"]}
        kinesis.describe_stream_summary.return_value = {
            "StreamDescriptionSummary": {
                "OpenShardCount": 1,
                "StreamStatus": "ACTIVE",
                "RetentionPeriodHours": 24,
            }
        }
        streams = list_streams(kinesis)
        self.assertEqual(streams[0]["name"], "nba-live-events")
        self.assertEqual(streams[0]["open_shards"], 1)

        kinesis.list_shards.return_value = {"Shards": [{"ShardId": "shardId-000000000000"}]}
        kinesis.get_shard_iterator.return_value = {"ShardIterator": "iter-1"}
        kinesis.get_records.return_value = {
            "Records": [
                {
                    "SequenceNumber": "1",
                    "PartitionKey": "0022300650",
                    "Data": json.dumps({"actionType": "3pt"}).encode("utf-8"),
                }
            ],
            "NextShardIterator": "iter-2",
            "MillisBehindLatest": 0,
        }
        recs = peek_stream_records(kinesis, "nba-live-events", limit=10)
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]["partition_key"], "0022300650")
        self.assertEqual(recs[0]["payload"], {"actionType": "3pt"})

    def test_list_tables_and_scan(self):
        ddb = MagicMock()
        ddb.list_tables.return_value = {"TableNames": ["playsynapse-delta-locks-local"]}
        self.assertEqual(list_tables(ddb), ["playsynapse-delta-locks-local"])

        ddb.describe_table.return_value = {
            "Table": {"TableStatus": "ACTIVE", "ItemCount": 1, "KeySchema": [{"AttributeName": "tablePath", "KeyType": "HASH"}]}
        }
        ddb.scan.return_value = {"Items": [{"tablePath": {"S": "s3://gold/nba/pbp/"}}]}
        res = scan_table(ddb, "playsynapse-delta-locks-local")
        self.assertEqual(res["status"], "ACTIVE")
        self.assertEqual(len(res["items"]), 1)

    def test_list_roles_with_inline_policies(self):
        iam = MagicMock()
        iam.list_roles.return_value = {
            "Roles": [{"RoleName": "playsynapse-stream-processor-local", "Arn": "arn:aws:iam::000000000000:role/sp"}]
        }
        iam.list_role_policies.return_value = {"PolicyNames": ["stream-processor-policy"]}
        iam.get_role_policy.return_value = {
            "PolicyDocument": {"Version": "2012-10-17", "Statement": [{"Effect": "Allow"}]}
        }
        roles = list_roles(iam)
        self.assertEqual(len(roles), 1)
        self.assertIn("stream-processor-policy", roles[0]["inline_policies"])


if __name__ == "__main__":
    unittest.main()
