################################################################################
# main.tf — Provider, Backend & Data Sources
# Project: AWS Real-Time Data Lakehouse for Healthcare Analytics
################################################################################

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.5"
    }
  }

  # Remote state stored in S3 (bootstrap this bucket manually first)
  backend "s3" {
    bucket         = "healthcare-lakehouse-tfstate"
    key            = "terraform/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "healthcare-lakehouse-tflock"
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
      Compliance  = "HIPAA"
      Owner       = "data-engineering"
      CostCenter  = "healthcare-analytics"
    }
  }
}

################################################################################
# Data Sources
################################################################################

data "aws_caller_identity" "current" {}

data "aws_availability_zones" "available" {
  state = "available"
}

data "aws_region" "current" {}

################################################################################
# Local values
################################################################################

locals {
  account_id  = data.aws_caller_identity.current.account_id
  region      = data.aws_region.current.name
  name_prefix = "${var.project_name}-${var.environment}"

  # HIPAA-required tags for audit trail
  hipaa_tags = {
    DataClassification = "PHI"
    EncryptionRequired = "true"
    AuditLogging       = "enabled"
    RetentionYears     = "7"
  }
}
