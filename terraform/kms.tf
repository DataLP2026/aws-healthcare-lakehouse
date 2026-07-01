################################################################################
# kms.tf — Customer-managed KMS keys for HIPAA encryption
################################################################################

resource "aws_kms_key" "s3_key" {
  description             = "KMS key for S3 bucket encryption (HIPAA)"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  tags                    = { Purpose = "s3-encryption", Compliance = "HIPAA" }
}

resource "aws_kms_alias" "s3_key" {
  name          = "alias/${local.name_prefix}-s3"
  target_key_id = aws_kms_key.s3_key.key_id
}

resource "aws_kms_key" "redshift_key" {
  description             = "KMS key for Redshift encryption (HIPAA)"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  tags                    = { Purpose = "redshift-encryption", Compliance = "HIPAA" }
}

resource "aws_kms_alias" "redshift_key" {
  name          = "alias/${local.name_prefix}-redshift"
  target_key_id = aws_kms_key.redshift_key.key_id
}

resource "aws_kms_key" "kinesis_key" {
  description             = "KMS key for Kinesis encryption (HIPAA)"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  tags                    = { Purpose = "kinesis-encryption", Compliance = "HIPAA" }
}
