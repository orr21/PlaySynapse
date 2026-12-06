"""Unit tests for playsynapse.aws configuration helpers."""

import os
import unittest
from unittest.mock import patch

from playsynapse.aws import (
    bronze_bucket,
    gold_uri,
    s3_storage_options,
    silver_uri,
)


class TestAwsConfig(unittest.TestCase):
    def test_s3_storage_options_localstack_mode(self):
        env = {
            "AWS_REGION": "us-east-1",
            "AWS_ENDPOINT_URL": "http://localstack:4566",
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
        }
        with patch.dict(os.environ, env, clear=True):
            opts = s3_storage_options()

        self.assertEqual(opts["AWS_REGION"], "us-east-1")
        self.assertEqual(opts["AWS_ENDPOINT_URL"], "http://localstack:4566")
        self.assertEqual(opts["AWS_ALLOW_HTTP"], "true")
        self.assertEqual(opts["AWS_S3_ALLOW_UNSAFE_RENAME"], "true")
        self.assertEqual(opts["AWS_ACCESS_KEY_ID"], "test")
        self.assertEqual(opts["AWS_SECRET_ACCESS_KEY"], "test")
        self.assertNotIn("AWS_S3_LOCKING_PROVIDER", opts)

    def test_s3_storage_options_real_aws_with_dynamodb_lock(self):
        env = {
            "AWS_REGION": "eu-west-1",
            "DELTA_LOCK_TABLE": "playsynapse-delta-locks-prod",
        }
        with patch.dict(os.environ, env, clear=True):
            opts = s3_storage_options()

        self.assertEqual(opts["AWS_REGION"], "eu-west-1")
        self.assertNotIn("AWS_ENDPOINT_URL", opts)
        self.assertNotIn("AWS_ALLOW_HTTP", opts)
        self.assertNotIn("AWS_S3_ALLOW_UNSAFE_RENAME", opts)
        self.assertNotIn("AWS_ACCESS_KEY_ID", opts)
        self.assertEqual(opts["AWS_S3_LOCKING_PROVIDER"], "dynamodb")
        self.assertEqual(opts["DELTA_DYNAMO_TABLE_NAME"], "playsynapse-delta-locks-prod")

    def test_bucket_and_uri_helpers(self):
        env = {
            "S3_BRONZE_BUCKET": "my-bronze",
            "S3_SILVER_BUCKET": "my-silver",
            "S3_GOLD_BUCKET": "my-gold",
        }
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(bronze_bucket(), "my-bronze")
            self.assertEqual(silver_uri("nba/pbp/"), "s3://my-silver/nba/pbp/")
            self.assertEqual(gold_uri("/nba/pbp/"), "s3://my-gold/nba/pbp/")


if __name__ == "__main__":
    unittest.main()
