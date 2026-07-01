################################################################################
# emr.tf — Amazon EMR Cluster for PySpark transformations
################################################################################

resource "aws_emr_cluster" "healthcare_emr" {
  name          = "${local.name_prefix}-emr-cluster"
  release_label = var.emr_release_label
  applications  = ["Spark", "Hadoop", "Hive", "Livy"]
  service_role  = aws_iam_role.emr_role.arn

  ec2_attributes {
    instance_profile        = aws_iam_instance_profile.emr_ec2_profile.arn
    subnet_id               = var.private_subnet_ids[0]
    emr_managed_master_security_group = aws_security_group.emr_master.id
    emr_managed_slave_security_group  = aws_security_group.emr_core.id
  }

  master_instance_group {
    instance_type = var.emr_master_instance_type
  }

  core_instance_group {
    instance_type  = var.emr_core_instance_type
    instance_count = var.emr_core_instance_count

    ebs_config {
      size                 = 100
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  log_uri = "s3://${aws_s3_bucket.glue_scripts.bucket}/emr-logs/"

  configurations_json = jsonencode([
    {
      Classification = "spark-defaults"
      Properties = {
        "spark.sql.adaptive.enabled"               = "true"
        "spark.sql.adaptive.coalescePartitions.enabled" = "true"
        "spark.dynamicAllocation.enabled"          = "true"
        "spark.shuffle.service.enabled"            = "true"
        "spark.serializer"                         = "org.apache.spark.serializer.KryoSerializer"
      }
    },
    {
      Classification = "spark-env"
      Properties     = {}
      Configurations = [
        {
          Classification = "export"
          Properties = {
            "PYSPARK_PYTHON" = "/usr/bin/python3"
          }
        }
      ]
    }
  ])

  bootstrap_action {
    name = "install-python-packages"
    path = "s3://${aws_s3_bucket.glue_scripts.bucket}/emr/bootstrap.sh"
  }

  auto_termination_policy {
    idle_timeout = 3600  # terminate if idle for 1 hour
  }

  tags = { Purpose = "pyspark-clinical-transforms" }
}

resource "aws_security_group" "emr_master" {
  name        = "${local.name_prefix}-emr-master-sg"
  description = "EMR master node security group"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "emr_core" {
  name        = "${local.name_prefix}-emr-core-sg"
  description = "EMR core node security group"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
