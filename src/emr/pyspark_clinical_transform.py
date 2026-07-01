"""
pyspark_clinical_transform.py
------------------------------
Amazon EMR PySpark Job: Large-scale clinical data transformation.

Processes 500GB+ of Silver-zone patient data to produce:
  - Aggregated clinical KPIs per provider / facility / diagnosis
  - Readmission risk scoring features
  - Regulatory reporting metrics (CMS, HEDIS)
  - Gold-zone Parquet output for Redshift COPY

Author: Lahari Peddakotla
"""

import sys
import logging
import argparse
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s"
)
logger = logging.getLogger(__name__)


# ─── Spark Session ────────────────────────────────────────────────────────────

def create_spark_session(app_name: str = "HealthcareClinicalTransform") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.parquet.mergeSchema", "false")
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.hadoop.fs.s3a.endpoint", "s3.amazonaws.com")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


# ─── KPI Computations ─────────────────────────────────────────────────────────

def compute_provider_kpis(df: DataFrame) -> DataFrame:
    """Aggregate clinical KPIs at provider level."""
    logger.info("Computing provider-level KPIs …")

    return (
        df
        .groupBy("provider_id", "facility_id", "year", "month")
        .agg(
            F.count("patient_id").alias("total_patients"),
            F.countDistinct("patient_id").alias("unique_patients"),
            F.avg("claim_amount").alias("avg_claim_amount"),
            F.sum("claim_amount").alias("total_claim_amount"),
            F.avg("length_of_stay_days").alias("avg_los_days"),
            F.percentile_approx("length_of_stay_days", 0.5).alias("median_los_days"),
            F.percentile_approx("length_of_stay_days", 0.9).alias("p90_los_days"),
            F.sum(
                F.when(F.col("insurance_approved") == True, 1).otherwise(0)
            ).alias("approved_claims"),
            F.sum(
                F.when(F.col("insurance_approved") == False, 1).otherwise(0)
            ).alias("denied_claims"),
            F.countDistinct("diagnosis_code").alias("unique_diagnoses"),
        )
        .withColumn(
            "claim_approval_rate",
            F.round(F.col("approved_claims") / F.col("total_patients") * 100, 2)
        )
        .withColumn("kpi_computed_at", F.current_timestamp())
    )


def compute_readmission_features(df: DataFrame) -> DataFrame:
    """
    Derive 30-day readmission risk features per patient.
    CMS defines readmission as a new inpatient admission within 30 days
    of a prior discharge.
    """
    logger.info("Computing 30-day readmission features …")

    window_patient = Window.partitionBy("patient_id").orderBy("admission_date")

    df_with_prev = (
        df
        .withColumn("prev_discharge_date", F.lag("discharge_date").over(window_patient))
        .withColumn(
            "days_since_last_discharge",
            F.datediff(F.col("admission_date"), F.col("prev_discharge_date"))
        )
        .withColumn(
            "is_30day_readmission",
            F.when(
                (F.col("days_since_last_discharge") >= 0) &
                (F.col("days_since_last_discharge") <= 30),
                1
            ).otherwise(0)
        )
    )

    return (
        df_with_prev
        .groupBy("patient_id")
        .agg(
            F.count("*").alias("total_admissions"),
            F.sum("is_30day_readmission").alias("readmissions_30d"),
            F.avg("claim_amount").alias("avg_claim_amount"),
            F.avg("length_of_stay_days").alias("avg_los"),
            F.max("admission_date").alias("last_admission_date"),
            F.countDistinct("diagnosis_code").alias("unique_conditions"),
            F.countDistinct("provider_id").alias("unique_providers"),
        )
        .withColumn(
            "readmission_rate_30d",
            F.round(F.col("readmissions_30d") / F.col("total_admissions") * 100, 2)
        )
        .withColumn(
            "readmission_risk_tier",
            F.when(F.col("readmission_rate_30d") >= 30, "HIGH")
             .when(F.col("readmission_rate_30d") >= 15, "MEDIUM")
             .otherwise("LOW")
        )
    )


def compute_diagnosis_trends(df: DataFrame) -> DataFrame:
    """Diagnose-code frequency and claim trends for regulatory reporting."""
    logger.info("Computing diagnosis-level trends …")

    window_diag = Window.partitionBy("diagnosis_code", "year", "month")

    return (
        df
        .groupBy("diagnosis_code", "year", "month", "facility_id")
        .agg(
            F.count("patient_id").alias("patient_count"),
            F.avg("claim_amount").alias("avg_claim"),
            F.sum("claim_amount").alias("total_claims"),
            F.avg("length_of_stay_days").alias("avg_los"),
        )
        .withColumn(
            "monthly_growth_pct",
            F.round(
                (F.col("patient_count") - F.lag("patient_count").over(
                    Window.partitionBy("diagnosis_code", "facility_id").orderBy("year", "month")
                )) / F.lag("patient_count").over(
                    Window.partitionBy("diagnosis_code", "facility_id").orderBy("year", "month")
                ) * 100,
                2
            )
        )
    )


# ─── Main ─────────────────────────────────────────────────────────────────────

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver_bucket", required=True)
    parser.add_argument("--gold_bucket",   required=True)
    parser.add_argument("--run_date",      default=datetime.utcnow().strftime("%Y-%m-%d"))
    parser.add_argument("--lookback_days", type=int, default=90)
    return parser.parse_args()


def main():
    args = parse_args()
    spark = create_spark_session()

    logger.info(f"EMR Job started | run_date={args.run_date} | lookback={args.lookback_days}d")

    # ── READ Silver patient records ────────────────────────────────────────────
    cutoff = (datetime.strptime(args.run_date, "%Y-%m-%d") - timedelta(days=args.lookback_days)).strftime("%Y-%m-%d")

    df_silver = (
        spark.read
        .parquet(f"s3://{args.silver_bucket}/patient-records/")
        .filter(F.col("admission_date") >= cutoff)
        .cache()
    )

    record_count = df_silver.count()
    logger.info(f"Loaded {record_count:,} Silver records (since {cutoff})")

    # ── COMPUTE KPIs ──────────────────────────────────────────────────────────
    df_provider_kpis     = compute_provider_kpis(df_silver)
    df_readmission       = compute_readmission_features(df_silver)
    df_diagnosis_trends  = compute_diagnosis_trends(df_silver)

    # ── WRITE Gold zone ───────────────────────────────────────────────────────
    def write_gold(df: DataFrame, table_name: str, partition_cols: list = None):
        path = f"s3://{args.gold_bucket}/{table_name}/"
        logger.info(f"Writing gold table: {table_name} → {path}")
        writer = df.coalesce(10).write.mode("overwrite").option("compression", "snappy")
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.parquet(path)
        logger.info(f"✅ {table_name} written.")

    write_gold(df_provider_kpis,    "provider_kpis",    ["year", "month"])
    write_gold(df_readmission,      "patient_readmission_features")
    write_gold(df_diagnosis_trends, "diagnosis_trends",  ["year", "month"])

    # ── GENERATE SUMMARY REPORT ───────────────────────────────────────────────
    high_risk = df_readmission.filter(F.col("readmission_risk_tier") == "HIGH").count()
    total_pts = df_readmission.count()

    logger.info("=" * 60)
    logger.info(f"  Total patients processed     : {total_pts:>10,}")
    logger.info(f"  High readmission risk count  : {high_risk:>10,}")
    logger.info(f"  High risk %                  : {high_risk/max(total_pts,1)*100:>9.1f}%")
    logger.info(f"  Provider KPI rows            : {df_provider_kpis.count():>10,}")
    logger.info(f"  Diagnosis trend rows         : {df_diagnosis_trends.count():>10,}")
    logger.info("=" * 60)

    spark.stop()
    logger.info("EMR job completed successfully.")


if __name__ == "__main__":
    main()
