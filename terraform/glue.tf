################################################################################
# glue.tf — AWS Glue Database, Crawlers, and ETL Jobs
################################################################################

# ─── Glue Data Catalog Database ───────────────────────────────────────────────
resource "aws_glue_catalog_database" "healthcare" {
  name        = "${replace(local.name_prefix, "-", "_")}_catalog"
  description = "Healthcare data lakehouse catalog — Bronze/Silver/Gold"
}

# ─── Glue Crawler: Bronze Zone ────────────────────────────────────────────────
resource "aws_glue_crawler" "bronze_crawler" {
  name          = "${local.name_prefix}-bronze-crawler"
  role          = aws_iam_role.glue_role.arn
  database_name = aws_glue_catalog_database.healthcare.name
  description   = "Crawl raw patient records in Bronze S3 zone"

  s3_target {
    path = "s3://${aws_s3_bucket.bronze.bucket}/patient-records/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  schedule = "cron(0 */6 * * ? *)"   # every 6 hours
}

resource "aws_glue_crawler" "silver_crawler" {
  name          = "${local.name_prefix}-silver-crawler"
  role          = aws_iam_role.glue_role.arn
  database_name = aws_glue_catalog_database.healthcare.name

  s3_target {
    path = "s3://${aws_s3_bucket.silver.bucket}/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  schedule = "cron(30 */6 * * ? *)"  # 30 min after bronze
}

# ─── Glue ETL Job: Bronze → Silver (patient records) ──────────────────────────
resource "aws_glue_job" "patient_records_etl" {
  name              = "${local.name_prefix}-patient-records-etl"
  role_arn          = aws_iam_role.glue_role.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 10
  timeout           = 60

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.glue_scripts.bucket}/glue/patient_records_etl.py"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = ""
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.glue_scripts.bucket}/spark-logs/"
    "--TempDir"                          = "s3://${aws_s3_bucket.glue_scripts.bucket}/temp/"
    "--SOURCE_BUCKET"                    = aws_s3_bucket.bronze.bucket
    "--TARGET_BUCKET"                    = aws_s3_bucket.silver.bucket
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.healthcare.name
    "--ENVIRONMENT"                      = var.environment
    "--KMS_KEY_ARN"                      = aws_kms_key.s3_key.arn
  }

  execution_property {
    max_concurrent_runs = 3
  }

  connections = []

  tags = { JobType = "etl", Zone = "bronze-to-silver" }
}

# ─── Glue Trigger: scheduled daily ────────────────────────────────────────────
resource "aws_glue_trigger" "patient_records_daily" {
  name     = "${local.name_prefix}-patient-records-daily"
  type     = "SCHEDULED"
  schedule = "cron(0 2 * * ? *)"   # 2 AM UTC daily

  actions {
    job_name = aws_glue_job.patient_records_etl.name
    arguments = {
      "--run_date" = "auto"
    }
  }
}
