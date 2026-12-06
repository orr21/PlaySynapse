resource "aws_kinesis_stream" "raw_events" {
  name             = "nba-live-events"
  shard_count      = var.kinesis_shard_count
  retention_period = 24
}

resource "aws_kinesis_stream" "gold_events" {
  name             = "nba-gold-events"
  shard_count      = var.kinesis_shard_count
  retention_period = 24
}
