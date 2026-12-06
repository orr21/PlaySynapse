"""Unit tests for stream_processor (ECS worker logic & AWS Lambda handler)."""

import base64
import json
import unittest
from unittest.mock import MagicMock, patch

from stream_processor.lambda_handler import handler
from stream_processor.processor import archive_to_bronze, process_records


class TestStreamProcessor(unittest.TestCase):
    def test_archive_to_bronze_writes_jsonl(self):
        s3 = MagicMock()
        events = [{"actionNumber": 1}, {"actionNumber": 2}]
        key = archive_to_bronze(s3, events, bucket="test-bronze")

        self.assertIsNotNone(key)
        self.assertTrue(key.startswith("nba/streaming/pbp/year="))
        self.assertTrue(key.endswith(".jsonl"))
        s3.put_object.assert_called_once()
        call_kwargs = s3.put_object.call_args.kwargs
        self.assertEqual(call_kwargs["Bucket"], "test-bronze")
        lines = call_kwargs["Body"].decode("utf-8").splitlines()
        self.assertEqual(len(lines), 2)

    @patch("playsynapse.prompt.fetch_team_names")
    def test_process_records_archives_and_publishes_to_gold_stream(self, mock_teams):
        mock_teams.return_value = {
            "home_full": "Boston Celtics",
            "away_full": "Miami Heat",
            "home_tri": "BOS",
            "away_tri": "MIA",
        }
        s3 = MagicMock()
        kinesis = MagicMock()
        kinesis.put_records.return_value = {"FailedRecordCount": 0}

        raw_events = [
            {
                "gameId": "0022400001",
                "period": 4,
                "clock": "PT01M10.00S",
                "actionType": "3pt",
                "shotResult": "Made",
                "playerName": "Tatum",
                "teamTricode": "BOS",
                "scoreHome": 105,
                "scoreAway": 102,
                "description": "Tatum 3PT",
            }
        ]
        count = process_records(
            raw_events,
            s3_client=s3,
            kinesis_client=kinesis,
            gold_stream="nba-gold-events",
            bronze_bucket_name="test-bronze",
        )

        self.assertEqual(count, 1)
        s3.put_object.assert_called_once()
        kinesis.put_records.assert_called_once()
        call_kwargs = kinesis.put_records.call_args.kwargs
        self.assertEqual(call_kwargs["StreamName"], "nba-gold-events")
        self.assertEqual(call_kwargs["Records"][0]["PartitionKey"], "0022400001")
        published_payload = json.loads(call_kwargs["Records"][0]["Data"].decode("utf-8"))
        self.assertEqual(published_payload["game_name"], "Boston Celtics vs Miami Heat")

    @patch("stream_processor.lambda_handler.make_boto3_client")
    @patch("playsynapse.prompt.fetch_team_names")
    def test_lambda_handler_decodes_base64_kinesis_event(self, mock_teams, mock_client):
        mock_teams.return_value = {
            "home_full": "Boston Celtics",
            "away_full": "Miami Heat",
            "home_tri": "BOS",
            "away_tri": "MIA",
        }
        s3 = MagicMock()
        kinesis = MagicMock()
        kinesis.put_records.return_value = {"FailedRecordCount": 0}
        mock_client.side_effect = lambda svc: s3 if svc == "s3" else kinesis

        payload = {
            "actionType": "2pt",
            "description": "Brown Layup",
            "period": 1,
            "clock": "PT10M00.00S",
        }
        encoded = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
        event = {
            "Records": [
                {
                    "kinesis": {
                        "partitionKey": "0022400001",
                        "data": encoded,
                    }
                }
            ]
        }

        res = handler(event, None)
        self.assertEqual(res, {"batchItemFailures": []})
        s3.put_object.assert_called_once()
        kinesis.put_records.assert_called_once()


TEAMS = {
    "home_full": "Boston Celtics",
    "away_full": "Miami Heat",
    "home_tri": "BOS",
    "away_tri": "MIA",
}


def _raw_event(action_number: int) -> dict:
    return {
        "gameId": "0022400001",
        "actionNumber": action_number,
        "period": 4,
        "clock": "PT01M10.00S",
        "actionType": "3pt",
        "shotResult": "Made",
        "playerName": "Tatum",
        "teamTricode": "BOS",
        "scoreHome": 105,
        "scoreAway": 102,
        "description": "Tatum 3PT",
    }


class TestPutRecordsRetry(unittest.TestCase):
    @patch("stream_processor.processor._sleep")
    @patch("playsynapse.prompt.fetch_team_names", return_value=TEAMS)
    def test_retries_only_failed_records_then_succeeds(self, _teams, mock_sleep):
        kinesis = MagicMock()
        kinesis.put_records.side_effect = [
            {
                "FailedRecordCount": 1,
                "Records": [
                    {"SequenceNumber": "1", "ShardId": "s"},
                    {"ErrorCode": "ProvisionedThroughputExceededException"},
                    {"SequenceNumber": "3", "ShardId": "s"},
                ],
            },
            {"FailedRecordCount": 0, "Records": [{"SequenceNumber": "2", "ShardId": "s"}]},
        ]

        count = process_records(
            [_raw_event(1), _raw_event(2), _raw_event(3)],
            s3_client=MagicMock(),
            kinesis_client=kinesis,
            gold_stream="nba-gold-events",
            bronze_bucket_name="test-bronze",
        )

        self.assertEqual(count, 3)
        self.assertEqual(kinesis.put_records.call_count, 2)
        first = kinesis.put_records.call_args_list[0].kwargs["Records"]
        retry = kinesis.put_records.call_args_list[1].kwargs["Records"]
        self.assertEqual(len(first), 3)
        self.assertEqual(len(retry), 1)
        self.assertEqual(retry[0], first[1])
        mock_sleep.assert_called_once_with(0.2)

    @patch("stream_processor.processor._sleep")
    @patch("playsynapse.prompt.fetch_team_names", return_value=TEAMS)
    def test_persistent_failure_reports_correct_published_count(self, _teams, mock_sleep):
        kinesis = MagicMock()
        ok = {"SequenceNumber": "1", "ShardId": "s"}
        bad = {"ErrorCode": "InternalFailure"}
        kinesis.put_records.side_effect = [
            {"FailedRecordCount": 2, "Records": [ok, bad, bad]},
            {"FailedRecordCount": 2, "Records": [bad, bad]},
            {"FailedRecordCount": 1, "Records": [ok, bad]},
        ]

        count = process_records(
            [_raw_event(1), _raw_event(2), _raw_event(3)],
            s3_client=MagicMock(),
            kinesis_client=kinesis,
            gold_stream="nba-gold-events",
            bronze_bucket_name="test-bronze",
        )

        # 1 ok on attempt 1, 1 ok on attempt 3, 1 never delivered.
        self.assertEqual(count, 2)
        self.assertEqual(kinesis.put_records.call_count, 3)
        self.assertEqual([c.args[0] for c in mock_sleep.call_args_list], [0.2, 0.4])


if __name__ == "__main__":
    unittest.main()
