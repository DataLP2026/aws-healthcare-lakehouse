################################################################################
# redshift.tf — Amazon Redshift Cluster (analytical serving layer)
################################################################################

resource "aws_redshift_subnet_group" "healthcare" {
  name       = "${local.name_prefix}-redshift-subnet-group"
  subnet_ids = var.private_subnet_ids
}

resource "aws_security_group" "redshift" {
  name        = "${local.name_prefix}-redshift-sg"
  description = "Redshift cluster security group"
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 5439
    to_port     = 5439
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/8"]   # Internal VPC only
    description = "Redshift port — internal access only"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_redshift_cluster" "healthcare_dw" {
  cluster_identifier        = "${local.name_prefix}-dw"
  database_name             = var.redshift_database_name
  master_username           = var.redshift_master_username
  master_password           = var.redshift_master_password
  node_type                 = var.redshift_node_type
  number_of_nodes           = var.redshift_number_of_nodes
  cluster_subnet_group_name = aws_redshift_subnet_group.healthcare.name
  vpc_security_group_ids    = [aws_security_group.redshift.id]
  publicly_accessible       = false
  encrypted                 = true
  kms_key_id                = aws_kms_key.redshift_key.arn
  enhanced_vpc_routing      = true
  skip_final_snapshot       = var.environment != "prod"
  final_snapshot_identifier = "${local.name_prefix}-final-snapshot"

  logging {
    enable               = true
    log_destination_type = "cloudwatch"
    log_exports          = ["connectionlog", "useractivitylog", "userlog"]
  }

  snapshot_copy {
    destination_region = "us-west-2"   # Cross-region DR
    retention_period   = 7
  }

  tags = merge(local.hipaa_tags, { Purpose = "analytical-dw" })
}

################################################################################
# lambda.tf — Lambda function for Kinesis stream processing
################################################################################

data "archive_file" "kinesis_processor" {
  type        = "zip"
  source_file = "${path.module}/../src/lambda/kinesis_stream_processor.py"
  output_path = "${path.module}/../.build/kinesis_processor.zip"
}

resource "aws_lambda_function" "kinesis_processor" {
  function_name    = "${local.name_prefix}-kinesis-processor"
  filename         = data.archive_file.kinesis_processor.output_path
  source_code_hash = data.archive_file.kinesis_processor.output_base64sha256
  handler          = "kinesis_stream_processor.lambda_handler"
  runtime          = "python3.12"
  role             = aws_iam_role.lambda_role.arn
  timeout          = 300
  memory_size      = 1024

  environment {
    variables = {
      BRONZE_BUCKET   = aws_s3_bucket.bronze.bucket
      SILVER_BUCKET   = aws_s3_bucket.silver.bucket
      KMS_KEY_ARN     = aws_kms_key.s3_key.arn
      ENVIRONMENT     = var.environment
      LOG_LEVEL       = var.environment == "prod" ? "WARNING" : "DEBUG"
    }
  }

  tracing_config {
    mode = "Active"   # AWS X-Ray tracing
  }

  dead_letter_config {
    target_arn = aws_sqs_queue.lambda_dlq.arn
  }

  tags = { Purpose = "kinesis-stream-processor" }
}

resource "aws_lambda_event_source_mapping" "kinesis_to_lambda" {
  event_source_arn              = aws_kinesis_stream.patient_events.arn
  function_name                 = aws_lambda_function.kinesis_processor.arn
  starting_position             = "LATEST"
  batch_size                    = 100
  parallelization_factor        = 4
  bisect_batch_on_function_error = true

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.lambda_dlq.arn
    }
  }
}

resource "aws_sqs_queue" "lambda_dlq" {
  name                      = "${local.name_prefix}-lambda-dlq"
  message_retention_seconds = 1209600  # 14 days
  kms_master_key_id         = aws_kms_key.s3_key.id
}

################################################################################
# cloudwatch.tf — Dashboards, alarms, and log groups
################################################################################

resource "aws_cloudwatch_log_group" "lambda_logs" {
  name              = "/aws/lambda/${aws_lambda_function.kinesis_processor.function_name}"
  retention_in_days = 90
  kms_key_id        = aws_kms_key.s3_key.arn
}

resource "aws_sns_topic" "alerts" {
  name              = "${local.name_prefix}-alerts"
  kms_master_key_id = aws_kms_key.s3_key.id
}

resource "aws_sns_topic_subscription" "email_alert" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ─── Kinesis Alarms ───────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "kinesis_iterator_age" {
  alarm_name          = "${local.name_prefix}-kinesis-iterator-age"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Maximum"
  threshold           = var.sla_threshold_minutes * 60 * 1000   # convert to ms
  alarm_description   = "Kinesis iterator age exceeds SLA threshold — possible consumer lag"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  dimensions          = { StreamName = aws_kinesis_stream.patient_events.name }
}

# ─── Lambda Error Alarm ───────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${local.name_prefix}-lambda-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "Sum"
  threshold           = 5
  alarm_actions       = [aws_sns_topic.alerts.arn]
  dimensions          = { FunctionName = aws_lambda_function.kinesis_processor.function_name }
}

# ─── Glue Job Failure Alarm ───────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  alarm_name          = "${local.name_prefix}-glue-job-failure"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# ─── CloudWatch Dashboard ─────────────────────────────────────────────────────
resource "aws_cloudwatch_dashboard" "healthcare_lakehouse" {
  dashboard_name = "${local.name_prefix}-overview"
  dashboard_body = jsonencode({
    widgets = [
      {
        type       = "metric"
        x          = 0; y = 0; width = 12; height = 6
        properties = {
          title   = "Kinesis Stream Throughput (Records/sec)"
          metrics = [["AWS/Kinesis", "IncomingRecords", "StreamName", aws_kinesis_stream.patient_events.name, { stat = "Sum", period = 60 }]]
          view    = "timeSeries"
        }
      },
      {
        type       = "metric"
        x          = 12; y = 0; width = 12; height = 6
        properties = {
          title   = "Lambda Invocations & Errors"
          metrics = [
            ["AWS/Lambda", "Invocations", "FunctionName", aws_lambda_function.kinesis_processor.function_name, { stat = "Sum" }],
            ["AWS/Lambda", "Errors", "FunctionName", aws_lambda_function.kinesis_processor.function_name, { stat = "Sum", color = "#d62728" }]
          ]
          view = "timeSeries"
        }
      },
      {
        type       = "metric"
        x          = 0; y = 6; width = 12; height = 6
        properties = {
          title   = "End-to-End Iterator Age (SLA Monitor)"
          metrics = [["AWS/Kinesis", "GetRecords.IteratorAgeMilliseconds", "StreamName", aws_kinesis_stream.patient_events.name, { stat = "Maximum" }]]
          annotations = { horizontal = [{ value = var.sla_threshold_minutes * 60000, label = "SLA Threshold", color = "#d62728" }] }
        }
      }
    ]
  })
}

################################################################################
# outputs.tf
################################################################################

output "bronze_bucket_name" {
  description = "S3 Bronze zone bucket name"
  value       = aws_s3_bucket.bronze.bucket
}

output "silver_bucket_name" {
  description = "S3 Silver zone bucket name"
  value       = aws_s3_bucket.silver.bucket
}

output "gold_bucket_name" {
  description = "S3 Gold zone bucket name"
  value       = aws_s3_bucket.gold.bucket
}

output "kinesis_stream_arn" {
  description = "Kinesis Data Stream ARN"
  value       = aws_kinesis_stream.patient_events.arn
}

output "redshift_endpoint" {
  description = "Redshift cluster endpoint"
  value       = aws_redshift_cluster.healthcare_dw.endpoint
  sensitive   = true
}

output "glue_job_name" {
  description = "Glue ETL job name"
  value       = aws_glue_job.patient_records_etl.name
}

output "cloudwatch_dashboard_url" {
  description = "CloudWatch Dashboard URL"
  value       = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home#dashboards:name=${aws_cloudwatch_dashboard.healthcare_lakehouse.dashboard_name}"
}
