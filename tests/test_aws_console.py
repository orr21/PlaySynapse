"""Unit tests for aws_console.explorer and syntax check for aws_console/app.py."""

import ast
import io
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

from aws_console.explorer import (
    bucket_stats,
    humanize_bytes,
    list_buckets,
    list_objects,
    list_prefix,
    list_queues,
    list_roles,
    list_streams,
    list_tables,
    medallion_layer,
    peek_queue_messages,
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

    def test_list_queues_counts(self):
        sqs = MagicMock()
        sqs.list_queues.return_value = {
            "QueueUrls": ["http://x/000/playsynapse-stream-dlq-local", "http://x/000/other"]
        }
        sqs.get_queue_attributes.side_effect = [
            {"Attributes": {"ApproximateNumberOfMessages": "3", "ApproximateNumberOfMessagesNotVisible": "1", "ApproximateNumberOfMessagesDelayed": "0"}},
            {"Attributes": {}},
        ]
        qs = list_queues(sqs)
        self.assertEqual([q["name"] for q in qs], ["other", "playsynapse-stream-dlq-local"])
        dlq = qs[1]
        self.assertEqual((dlq["visible"], dlq["in_flight"], dlq["delayed"]), (3, 1, 0))
        self.assertEqual(qs[0]["visible"], 0)

    def test_list_queues_empty(self):
        sqs = MagicMock()
        sqs.list_queues.return_value = {}
        self.assertEqual(list_queues(sqs), [])

    def test_peek_queue_messages_is_non_destructive(self):
        sqs = MagicMock()
        envelope = {"reason": "bad json", "stage": "parse", "source": "kinesis", "failed_at": "2026-01-01T00:00:00Z", "payload": {"a": 1}}
        sqs.receive_message.return_value = {
            "Messages": [
                {"MessageId": "m1", "ReceiptHandle": "h1", "Body": json.dumps(envelope)},
                {"MessageId": "m2", "ReceiptHandle": "h2", "Body": "not json"},
            ]
        }
        msgs = peek_queue_messages(sqs, "http://q", 50)
        self.assertEqual(sqs.receive_message.call_args.kwargs["MaxNumberOfMessages"], 10)
        self.assertEqual(sqs.change_message_visibility.call_count, 2)
        for call in sqs.change_message_visibility.call_args_list:
            self.assertEqual(call.kwargs["VisibilityTimeout"], 0)
        sqs.delete_message.assert_not_called()
        self.assertEqual(msgs[0]["reason"], "bad json")
        self.assertEqual(msgs[0]["stage"], "parse")
        self.assertEqual(msgs[0]["payload"], {"a": 1})
        self.assertEqual(msgs[1]["body"], "not json")
        self.assertIsNone(msgs[1]["reason"])

    def test_list_prefix_and_bucket_stats(self):
        s3 = MagicMock()
        s3.list_objects_v2.return_value = {
            "CommonPrefixes": [{"Prefix": "nba/pbp/"}],
            "Contents": [
                {"Key": "nba/", "Size": 0},
                {"Key": "nba/a.json", "Size": 5, "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc)},
            ],
        }
        res = list_prefix(s3, "b", "nba/")
        self.assertEqual(res["folders"], ["nba/pbp/"])
        self.assertEqual([f["key"] for f in res["files"]], ["nba/a.json"])
        self.assertEqual(s3.list_objects_v2.call_args.kwargs["Delimiter"], "/")

        s3.list_objects_v2.side_effect = [
            {"Contents": [{"Key": "a", "Size": 10}], "IsTruncated": True, "NextContinuationToken": "t"},
            {"Contents": [{"Key": "b", "Size": 20}], "IsTruncated": False},
        ]
        self.assertEqual(bucket_stats(s3, "b"), {"objects": 2, "size_bytes": 30, "truncated": False})

    def test_small_helpers(self):
        self.assertEqual(medallion_layer("playsynapse-Gold-local"), "gold")
        self.assertEqual(medallion_layer("logs"), "other")
        self.assertEqual(humanize_bytes(512), "512 B")
        self.assertEqual(humanize_bytes(1536), "1.5 KiB")


class TestAwsConsolePages(unittest.TestCase):
    """Runs each page with AppTest against fake explorer functions."""

    PAGES = ["overview", "s3", "kinesis", "sqs", "dynamodb", "iam"]

    def setUp(self):
        pytest = __import__("pytest")
        pytest.importorskip("streamlit")
        self.console_dir = str(Path(__file__).resolve().parents[1] / "aws_console")
        sys.path.insert(0, self.console_dir)

    def tearDown(self):
        sys.path.remove(self.console_dir)
        for mod in ("views", "explorer"):
            sys.modules.pop(mod, None)

    def _script(self, page: str, populated: bool) -> str:
        return f"""
import sys
sys.path.insert(0, {self.console_dir!r})
from datetime import datetime
import explorer, views
from unittest.mock import MagicMock
views.get_client = lambda s: MagicMock()
import streamlit as st
st.cache_data.clear()
POP = {populated!r}
explorer.list_buckets = lambda c: [{{"name": "ps-bronze-local", "created_at": ""}}] if POP else []
explorer.bucket_stats = lambda c, b: {{"objects": 3, "size_bytes": 2048, "truncated": False}}
explorer.list_prefix = lambda c, b, p="": {{"folders": ["nba/"], "files": [{{"key": "x.json", "size_bytes": 7, "last_modified": datetime(2026,1,1)}}]}}
explorer.preview_object = lambda c, b, k: {{"is_binary": False, "truncated": False, "size_bytes": 7, "preview": '{{"a": 1}}'}}
explorer.list_streams = lambda c: [{{"name": "ev", "status": "ACTIVE", "open_shards": 1, "retention_hours": 24}}] if POP else []
explorer.peek_stream_records = lambda c, s, limit=25: [{{"shard_id": "s", "sequence_number": "123456789012345", "partition_key": "k", "arrival_time": "t", "payload": {{"x": 1}}}}]
explorer.list_queues = lambda c: [{{"name": "ps-stream-dlq-local", "url": "u", "visible": 2, "in_flight": 0, "delayed": 0}}] if POP else []
explorer.peek_queue_messages = lambda c, u, n=10: [{{"message_id": "abcdefgh12", "reason": "r", "stage": "parse", "source": "kinesis", "failed_at": "2026-01-01T00:00:00", "payload": {{"a": 1}}, "body": {{"a": 1}}}}]
explorer.list_tables = lambda c: ["locks"] if POP else []
explorer.scan_table = lambda c, t, limit=50: {{"table_name": t, "status": "ACTIVE", "item_count": 1, "key_schema": [{{"AttributeName": "p", "KeyType": "HASH"}}], "items": [{{"p": {{"S": "x"}}}}]}}
explorer.list_roles = lambda c: [{{"role_name": "r", "arn": "arn", "inline_policies": {{"p": {{"Version": "1"}}}}}}] if POP else []
views.page_{page}()
"""

    def test_each_page_populated_and_empty(self):
        from streamlit.testing.v1 import AppTest

        for populated in (True, False):
            for page in self.PAGES:
                with self.subTest(page=page, populated=populated):
                    at = AppTest.from_string(self._script(page, populated), default_timeout=20).run()
                    self.assertFalse(at.exception, [e.value for e in at.exception])
                    if not populated:
                        self.assertTrue(at.info or page in ("overview",), page)


if __name__ == "__main__":
    unittest.main()
