"""
kinesis_stream_processor.py
----------------------------
AWS Lambda handler for real-time Kinesis Data Stream processing.

Flow:
  Kinesis → Lambda (batch of records) → decode → validate → mask PHI →
  write micro-batch to Bronze S3 → emit CloudWatch metrics

Target: sub-3-minute end-to-end delivery latency (5M+ events/day).

Author: Lahari Peddakotla
"""

import os
import json
import base64
import hashlib
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.config import Config

# ─── Configuration ────────────────────────────────────────────────────────────
LOG_LEVEL     = os.environ.get("LOG_LEVEL", "INFO")
BRONZE_BUCKET = os.environ["BRONZE_BUCKET"]
SILVER_BUCKET = os.environ.get("SILVER_BUCKET", "")
ENVIRONMENT   = os.environ.get("ENVIRONMENT", "dev")
HIPAA_SALT    = os.environ.get("HIPAA_SALT", "REPLACE_WITH_SSM_PARAM")

logging.basicConfig(level=getattr(logging, LOG_LEVEL))
logger = logging.getLogger(__name__)

# ─── AWS Clients ──────────────────────────────────────────────────────────────
_boto_config = Config(retries={"max_attempts": 3, "mode": "adaptive"})
s3_client  = boto3.client("s3",         config=_boto_config)
cw_client  = boto3.client("cloudwatch", config=_boto_config)

# ─── PHI Fields to mask immediately upon receipt ──────────────────────────────
PHI_FIELDS = {"first_name", "last_name", "ssn", "email", "phone_number", "address", "mrn"}


def _mask_field(value: str) -> str:
    """SHA-256 HMAC token — deterministic, non-reversible."""
    return hashlib.sha256(f"{value}|{HIPAA_SALT}".encode()).hexdigest()


def mask_phi_record(record: dict) -> dict:
    """Mask all PHI fields in a patient record dict."""
    masked = record.copy()
    for field in PHI_FIELDS:
        if field in masked and masked[field]:
            masked[field] = _mask_field(str(masked[field]))
    # Truncate zip code to first 3 digits per HIPAA Safe Harbor
    if "zip_code" in masked and masked["zip_code"]:
        masked["zip_code"] = str(masked["zip_code"])[:3]
    # Generalise DOB to year only
    if "date_of_birth" in masked and masked["date_of_birth"]:
        try:
            masked["dob_year"] = masked["date_of_birth"][:4]
        except Exception:
            masked["dob_year"] = None
        del masked["date_of_birth"]
    masked["_phi_masked"] = True
    masked["_mask_timestamp"] = datetime.now(timezone.utc).isoformat()
    return masked


# ─── Record Validation ────────────────────────────────────────────────────────

REQUIRED_FIELDS = {"patient_id", "event_timestamp", "source_system"}

def validate_record(record: dict) -> tuple[bool, str]:
    """Return (is_valid, reason). Quick structural checks before processing."""
    missing = REQUIRED_FIELDS - set(record.keys())
    if missing:
        return False, f"Missing required fields: {missing}"
    if not record.get("patient_id"):
        return False, "patient_id is null/empty"
    return True, ""


# ─── S3 Writer ────────────────────────────────────────────────────────────────

def write_batch_to_s3(records: list[dict], bucket: str, prefix: str) -> str:
    """
    Write a list of JSON records as a newline-delimited JSON (NDJSON) file.
    Key pattern: <prefix>/year=YYYY/month=MM/day=DD/<uuid>.ndjson
    """
    now   = datetime.now(timezone.utc)
    key   = (
        f"{prefix}/year={now.year}/month={now.month:02d}/day={now.day:02d}"
        f"/{uuid.uuid4()}.ndjson"
    )
    body  = "\n".join(json.dumps(r, default=str) for r in records)

    s3_client.put_object(
        Bucket      = bucket,
        Key         = key,
        Body        = body.encode("utf-8"),
        ContentType = "application/x-ndjson",
        ServerSideEncryption = "aws:kms",
    )
    logger.info(f"Wrote {len(records)} records → s3://{bucket}/{key}")
    return key


# ─── CloudWatch Metrics ───────────────────────────────────────────────────────

def emit_metrics(processed: int, failed: int, duration_ms: float) -> None:
    """Emit processing metrics to CloudWatch for SLA dashboard."""
    try:
        dims = [{"Name": "Environment", "Value": ENVIRONMENT}]
        cw_client.put_metric_data(
            Namespace  = "HealthcareLakehouse/KinesisProcessor",
            MetricData = [
                {"MetricName": "RecordsProcessed", "Value": processed,    "Unit": "Count",        "Dimensions": dims},
                {"MetricName": "RecordsFailed",    "Value": failed,       "Unit": "Count",        "Dimensions": dims},
                {"MetricName": "BatchDurationMs",  "Value": duration_ms,  "Unit": "Milliseconds", "Dimensions": dims},
            ]
        )
    except Exception as e:
        logger.warning(f"Failed to emit CloudWatch metrics: {e}")


# ─── Lambda Handler ───────────────────────────────────────────────────────────

def lambda_handler(event: dict, context: Any) -> dict:
    """
    Process a batch of Kinesis records.

    Each Kinesis record Data field is base64-encoded JSON representing
    a patient clinical event.
    """
    start_time = time.time()
    kinesis_records = event.get("Records", [])
    logger.info(f"Received {len(kinesis_records)} Kinesis records")

    valid_records   = []
    invalid_records = []
    failed_count    = 0

    for kinesis_record in kinesis_records:
        try:
            # Decode base64 Kinesis payload
            payload_b64 = kinesis_record["kinesis"]["data"]
            payload_str = base64.b64decode(payload_b64).decode("utf-8")
            record      = json.loads(payload_str)

            # Validate
            is_valid, reason = validate_record(record)
            if not is_valid:
                logger.warning(f"Invalid record skipped: {reason} | record_id={record.get('patient_id', 'UNKNOWN')}")
                invalid_records.append({"record": record, "reason": reason})
                continue

            # Enrich with ingestion metadata
            record["_kinesis_shard_id"]           = kinesis_record["kinesis"].get("partitionKey")
            record["_kinesis_sequence_number"]    = kinesis_record["kinesis"].get("sequenceNumber")
            record["_lambda_ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()
            record["_environment"]                = ENVIRONMENT

            # Mask PHI immediately (HIPAA: mask before storage)
            masked_record = mask_phi_record(record)
            valid_records.append(masked_record)

        except (json.JSONDecodeError, KeyError, UnicodeDecodeError) as e:
            failed_count += 1
            logger.error(f"Failed to decode record: {e}")

    # Write to Bronze (masked records)
    if valid_records:
        write_batch_to_s3(valid_records, BRONZE_BUCKET, "patient-records/streaming")

    # Write failures to DLQ-style prefix for investigation
    if invalid_records:
        write_batch_to_s3(invalid_records, BRONZE_BUCKET, "_invalid/patient-records")

    elapsed_ms = (time.time() - start_time) * 1000
    emit_metrics(len(valid_records), failed_count + len(invalid_records), elapsed_ms)

    logger.info(
        f"Batch complete | processed={len(valid_records)} "
        f"invalid={len(invalid_records)} failed={failed_count} "
        f"duration={elapsed_ms:.0f}ms"
    )

    return {
        "statusCode":       200,
        "recordsProcessed": len(valid_records),
        "recordsInvalid":   len(invalid_records),
        "recordsFailed":    failed_count,
        "durationMs":       round(elapsed_ms, 2),
    }
