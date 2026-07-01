################################################################################
# kinesis.tf — Kinesis Data Stream for real-time patient event ingestion
################################################################################

resource "aws_kinesis_stream" "patient_events" {
  name             = "${local.name_prefix}-patient-events"
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.kinesis_key.arn

  tags = { Purpose = "real-time-patient-events" }
}

resource "aws_kinesis_stream_consumer" "lambda_consumer" {
  name       = "${local.name_prefix}-lambda-consumer"
  stream_arn = aws_kinesis_stream.patient_events.arn
}
