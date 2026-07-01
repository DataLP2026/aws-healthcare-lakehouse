################################################################################
# s3.tf — S3 Lakehouse Zones (Bronze / Silver / Gold)
# All buckets: versioning, KMS encryption, access logging, lifecycle rules
################################################################################

# ─── Logging Bucket ───────────────────────────────────────────────────────────
resource "aws_s3_bucket" "access_logs" {
  bucket        = "${local.name_prefix}-access-logs-${local.account_id}"
  force_destroy = var.environment != "prod"
}

resource "aws_s3_bucket_versioning" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.s3_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "access_logs" {
  bucket                  = aws_s3_bucket.access_logs.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ─── Bronze Zone (Raw / Landing) ──────────────────────────────────────────────
resource "aws_s3_bucket" "bronze" {
  bucket        = "${local.name_prefix}-bronze-${local.account_id}"
  force_destroy = var.environment != "prod"
  tags          = merge(local.hipaa_tags, { Zone = "bronze", Layer = "raw" })
}

resource "aws_s3_bucket_versioning" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.s3_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "bronze" {
  bucket                  = aws_s3_bucket.bronze.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_logging" "bronze" {
  bucket        = aws_s3_bucket.bronze.id
  target_bucket = aws_s3_bucket.access_logs.id
  target_prefix = "bronze/"
}

resource "aws_s3_bucket_lifecycle_configuration" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  rule {
    id     = "bronze-lifecycle"
    status = "Enabled"
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

# ─── Silver Zone (Cleansed / Masked) ──────────────────────────────────────────
resource "aws_s3_bucket" "silver" {
  bucket        = "${local.name_prefix}-silver-${local.account_id}"
  force_destroy = var.environment != "prod"
  tags          = merge(local.hipaa_tags, { Zone = "silver", Layer = "curated" })
}

resource "aws_s3_bucket_versioning" "silver" {
  bucket = aws_s3_bucket.silver.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "silver" {
  bucket = aws_s3_bucket.silver.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.s3_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "silver" {
  bucket                  = aws_s3_bucket.silver.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_logging" "silver" {
  bucket        = aws_s3_bucket.silver.id
  target_bucket = aws_s3_bucket.access_logs.id
  target_prefix = "silver/"
}

# ─── Gold Zone (Aggregated / Analytics-Ready) ─────────────────────────────────
resource "aws_s3_bucket" "gold" {
  bucket        = "${local.name_prefix}-gold-${local.account_id}"
  force_destroy = var.environment != "prod"
  tags          = merge(local.hipaa_tags, { Zone = "gold", Layer = "serving" })
}

resource "aws_s3_bucket_versioning" "gold" {
  bucket = aws_s3_bucket.gold.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "gold" {
  bucket = aws_s3_bucket.gold.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.s3_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "gold" {
  bucket                  = aws_s3_bucket.gold.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_logging" "gold" {
  bucket        = aws_s3_bucket.gold.id
  target_bucket = aws_s3_bucket.access_logs.id
  target_prefix = "gold/"
}

# ─── Glue Scripts Bucket ──────────────────────────────────────────────────────
resource "aws_s3_bucket" "glue_scripts" {
  bucket        = "${local.name_prefix}-glue-scripts-${local.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "glue_scripts" {
  bucket = aws_s3_bucket.glue_scripts.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.s3_key.arn
    }
  }
}

resource "aws_s3_bucket_public_access_block" "glue_scripts" {
  bucket                  = aws_s3_bucket.glue_scripts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Upload Glue ETL script
resource "aws_s3_object" "patient_records_etl" {
  bucket = aws_s3_bucket.glue_scripts.id
  key    = "glue/patient_records_etl.py"
  source = "${path.module}/../src/glue/patient_records_etl.py"
  etag   = filemd5("${path.module}/../src/glue/patient_records_etl.py")
}
