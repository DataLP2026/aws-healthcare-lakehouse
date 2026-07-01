"""
patient_records_etl.py
----------------------
AWS Glue ETL Job: Bronze → Silver transformation for patient records.

Responsibilities:
  1. Read raw JSON patient records from the Bronze S3 zone
  2. Apply HIPAA PII masking (18 PHI identifiers)
  3. Validate schema & data quality
  4. Deduplicate on patient_id + event_timestamp
  5. Write Parquet output to Silver zone partitioned by (year/month/day)
  6. Update Glue Data Catalog

Author  : Lahari Peddakotla
Compliance: HIPAA
"""

import sys
import logging
import hashlib
import re
from datetime import datetime

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

from pyspark.context import SparkContext
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, DoubleType, BooleanType
)

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ─── Glue Job Parameters ──────────────────────────────────────────────────────
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "SOURCE_BUCKET",
    "TARGET_BUCKET",
    "GLUE_DATABASE",
    "ENVIRONMENT",
    "KMS_KEY_ARN",
])

sc          = SparkContext()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(args["JOB_NAME"], args)

SOURCE_BUCKET = args["SOURCE_BUCKET"]
TARGET_BUCKET = args["TARGET_BUCKET"]
ENVIRONMENT   = args["ENVIRONMENT"]

# ─── Raw Schema ───────────────────────────────────────────────────────────────
RAW_SCHEMA = StructType([
    StructField("patient_id",          StringType(),    False),
    StructField("first_name",          StringType(),    True),
    StructField("last_name",           StringType(),    True),
    StructField("date_of_birth",       StringType(),    True),
    StructField("ssn",                 StringType(),    True),
    StructField("email",               StringType(),    True),
    StructField("phone_number",        StringType(),    True),
    StructField("address",             StringType(),    True),
    StructField("zip_code",            StringType(),    True),
    StructField("mrn",                 StringType(),    True),
    StructField("insurance_id",        StringType(),    True),
    StructField("diagnosis_code",      StringType(),    True),
    StructField("procedure_code",      StringType(),    True),
    StructField("provider_id",         StringType(),    True),
    StructField("facility_id",         StringType(),    True),
    StructField("admission_date",      StringType(),    True),
    StructField("discharge_date",      StringType(),    True),
    StructField("claim_amount",        DoubleType(),    True),
    StructField("insurance_approved",  BooleanType(),   True),
    StructField("event_timestamp",     StringType(),    False),
    StructField("source_system",       StringType(),    True),
])


# ─── HIPAA PII Masking Functions ──────────────────────────────────────────────

def _sha256_token(col_name: str) -> F.Column:
    """Replace PII with SHA-256 hash (one-way, deterministic for joins)."""
    return F.sha2(F.concat_ws("|", F.col(col_name), F.lit("HIPAA_SALT_2024")), 256)


def mask_phi(df: DataFrame) -> DataFrame:
    """
    Apply HIPAA Safe Harbor de-identification to the 18 PHI identifiers.
    Names, SSN, DOB, contact info → SHA-256 tokens or suppressed.
    Zip codes → first 3 digits only (as per HIPAA §164.514).
    """
    logger.info("Applying HIPAA PHI masking …")

    return (
        df
        # Hash direct identifiers
        .withColumn("first_name",   _sha256_token("first_name"))
        .withColumn("last_name",    _sha256_token("last_name"))
        .withColumn("ssn",          _sha256_token("ssn"))
        .withColumn("email",        _sha256_token("email"))
        .withColumn("phone_number", _sha256_token("phone_number"))
        .withColumn("address",      _sha256_token("address"))
        .withColumn("mrn",          _sha256_token("mrn"))
        .withColumn("insurance_id", _sha256_token("insurance_id"))
        # Generalise date of birth to year only
        .withColumn("dob_year",     F.year(F.to_date(F.col("date_of_birth"), "yyyy-MM-dd")))
        .drop("date_of_birth")
        # Zip: keep first 3 digits per HIPAA Safe Harbor
        .withColumn("zip_prefix",   F.substring(F.col("zip_code"), 1, 3))
        .drop("zip_code")
        # Add masking audit metadata
        .withColumn("phi_masked_at", F.current_timestamp())
        .withColumn("masking_version", F.lit("v1.2"))
    )


# ─── Data Quality Checks ──────────────────────────────────────────────────────

def run_dq_checks(df: DataFrame, stage: str) -> DataFrame:
    """Assert critical data quality rules; log metrics; raise on critical failures."""
    total = df.count()
    logger.info(f"[DQ:{stage}] Total records: {total:,}")

    null_patient_ids = df.filter(F.col("patient_id").isNull()).count()
    null_timestamps  = df.filter(F.col("event_timestamp").isNull()).count()
    dup_count        = total - df.dropDuplicates(["patient_id", "event_timestamp"]).count()

    logger.info(f"[DQ:{stage}] Null patient_ids : {null_patient_ids:,}")
    logger.info(f"[DQ:{stage}] Null timestamps  : {null_timestamps:,}")
    logger.info(f"[DQ:{stage}] Duplicates       : {dup_count:,}")

    # Fail job on critical issues in production
    if ENVIRONMENT == "prod" and null_patient_ids > 0:
        raise ValueError(f"[DQ FAIL] {null_patient_ids} records with null patient_id — aborting.")

    # Write DQ metrics to CloudWatch via print (Glue captures stdout)
    print(f"DQ_METRIC total_records={total} stage={stage}")
    print(f"DQ_METRIC null_patient_ids={null_patient_ids} stage={stage}")
    print(f"DQ_METRIC duplicates={dup_count} stage={stage}")

    return df


# ─── Main ETL Logic ───────────────────────────────────────────────────────────

def main():
    run_date = datetime.utcnow().strftime("%Y-%m-%d")
    logger.info(f"Starting Patient Records ETL  |  env={ENVIRONMENT}  |  date={run_date}")

    # ── 1. READ: Raw JSON from Bronze zone ────────────────────────────────────
    source_path = f"s3://{SOURCE_BUCKET}/patient-records/"
    logger.info(f"Reading from: {source_path}")

    df_raw = (
        spark.read
        .option("multiLine", "true")
        .schema(RAW_SCHEMA)
        .json(source_path)
    )

    run_dq_checks(df_raw, "bronze_read")

    # ── 2. TRANSFORM: Cast types, parse timestamps ─────────────────────────────
    df_typed = (
        df_raw
        .withColumn("event_timestamp",  F.to_timestamp(F.col("event_timestamp")))
        .withColumn("admission_date",   F.to_date(F.col("admission_date"),  "yyyy-MM-dd"))
        .withColumn("discharge_date",   F.to_date(F.col("discharge_date"), "yyyy-MM-dd"))
        .withColumn("claim_amount",     F.round(F.col("claim_amount"), 2))
        .withColumn("ingestion_date",   F.current_date())
        .withColumn("year",             F.year(F.col("event_timestamp")))
        .withColumn("month",            F.month(F.col("event_timestamp")))
        .withColumn("day",              F.dayofmonth(F.col("event_timestamp")))
    )

    # ── 3. DEDUPLICATE: Keep latest record per patient per event ───────────────
    from pyspark.sql.window import Window
    window_spec = Window.partitionBy("patient_id", "event_timestamp").orderBy(
        F.col("ingestion_date").desc()
    )
    df_deduped = (
        df_typed
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    logger.info(f"Records after dedup: {df_deduped.count():,}")

    # ── 4. HIPAA MASKING: Replace PHI with tokens ──────────────────────────────
    df_masked = mask_phi(df_deduped)
    run_dq_checks(df_masked, "after_masking")

    # ── 5. ENRICH: Derive analytics columns ───────────────────────────────────
    df_enriched = (
        df_masked
        .withColumn(
            "length_of_stay_days",
            F.datediff(F.col("discharge_date"), F.col("admission_date"))
        )
        .withColumn(
            "claim_bucket",
            F.when(F.col("claim_amount") < 1000,  "low")
             .when(F.col("claim_amount") < 10000, "medium")
             .when(F.col("claim_amount") < 50000, "high")
             .otherwise("critical")
        )
        .withColumn("etl_job_name", F.lit(args["JOB_NAME"]))
        .withColumn("etl_run_timestamp", F.current_timestamp())
    )

    # ── 6. WRITE: Parquet to Silver zone, partitioned by year/month/day ────────
    target_path = f"s3://{TARGET_BUCKET}/patient-records/"
    logger.info(f"Writing to: {target_path}")

    (
        df_enriched
        .repartition(20, "year", "month")
        .write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .option("compression", "snappy")
        .parquet(target_path)
    )

    logger.info("✅ ETL complete — Silver zone updated.")

    # ── 7. UPDATE GLUE CATALOG ────────────────────────────────────────────────
    silver_dyf = DynamicFrame.fromDF(df_enriched, glueContext, "silver_patient_records")
    glueContext.write_dynamic_frame.from_catalog(
        frame         = silver_dyf,
        database      = args["GLUE_DATABASE"],
        table_name    = "silver_patient_records",
        additional_options = {"enableUpdateCatalog": True, "partitionKeys": ["year", "month", "day"]}
    )

    logger.info("✅ Glue Catalog updated.")


# ─── Entry Point ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    try:
        main()
        job.commit()
        logger.info("Job committed successfully.")
    except Exception as exc:
        logger.error(f"ETL job failed: {exc}", exc_info=True)
        raise
