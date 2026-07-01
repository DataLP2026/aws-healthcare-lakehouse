################################################################################
# variables.tf — Input Variables
################################################################################

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Name prefix for all resources"
  type        = string
  default     = "healthcare-lakehouse"
}

variable "environment" {
  description = "Deployment environment (dev / staging / prod)"
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging, or prod."
  }
}

variable "vpc_id" {
  description = "VPC ID where resources will be deployed"
  type        = string
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs for EMR and Redshift"
  type        = list(string)
}

variable "public_subnet_ids" {
  description = "List of public subnet IDs"
  type        = list(string)
}

# ─── Kinesis ───────────────────────────────────────────────────────────────────
variable "kinesis_shard_count" {
  description = "Number of shards for Kinesis Data Stream"
  type        = number
  default     = 4
}

variable "kinesis_retention_hours" {
  description = "Kinesis data retention period in hours (max 168)"
  type        = number
  default     = 24
}

# ─── EMR ──────────────────────────────────────────────────────────────────────
variable "emr_release_label" {
  description = "Amazon EMR release label"
  type        = string
  default     = "emr-6.15.0"
}

variable "emr_master_instance_type" {
  description = "EC2 instance type for EMR master node"
  type        = string
  default     = "m5.xlarge"
}

variable "emr_core_instance_type" {
  description = "EC2 instance type for EMR core nodes"
  type        = string
  default     = "m5.2xlarge"
}

variable "emr_core_instance_count" {
  description = "Number of EMR core instances"
  type        = number
  default     = 3
}

# ─── Redshift ─────────────────────────────────────────────────────────────────
variable "redshift_node_type" {
  description = "Redshift node type"
  type        = string
  default     = "ra3.xlplus"
}

variable "redshift_number_of_nodes" {
  description = "Number of Redshift nodes"
  type        = number
  default     = 2
}

variable "redshift_master_username" {
  description = "Redshift master username"
  type        = string
  sensitive   = true
}

variable "redshift_master_password" {
  description = "Redshift master password (use AWS Secrets Manager in prod)"
  type        = string
  sensitive   = true
}

variable "redshift_database_name" {
  description = "Redshift database name"
  type        = string
  default     = "healthcare_dw"
}

# ─── Alerting ─────────────────────────────────────────────────────────────────
variable "alert_email" {
  description = "Email address for CloudWatch alarm notifications"
  type        = string
}

variable "sla_threshold_minutes" {
  description = "End-to-end SLA target in minutes (triggers alarm if breached)"
  type        = number
  default     = 3
}
