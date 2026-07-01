"""
synthetic_patient_data.py
--------------------------
Generates HIPAA-safe synthetic patient records for testing and development.

All data is completely synthetic — no real PHI is used.
Produces realistic distributions matching healthcare data patterns.

Usage:
    python synthetic_patient_data.py --records 10000 --output ./data/raw/
    python synthetic_patient_data.py --records 100000 --s3-bucket my-bronze-bucket --s3-prefix patient-records/
"""

import argparse
import json
import random
import uuid
import os
import gzip
from datetime import datetime, timedelta, date
from typing import Generator

import boto3

# ─── Lookup Tables ────────────────────────────────────────────────────────────

FIRST_NAMES = ["James", "Mary", "John", "Patricia", "Robert", "Jennifer", "Michael",
               "Linda", "William", "Barbara", "David", "Susan", "Richard", "Jessica"]

LAST_NAMES  = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
               "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Wilson"]

DIAGNOSIS_CODES = [
    ("E11.9",  "Type 2 diabetes mellitus without complications"),
    ("I10",    "Essential (primary) hypertension"),
    ("J44.1",  "Chronic obstructive pulmonary disease with acute exacerbation"),
    ("F32.9",  "Major depressive disorder, single episode, unspecified"),
    ("M54.5",  "Low back pain"),
    ("I25.10", "Atherosclerotic heart disease of native coronary artery without angina"),
    ("N18.3",  "Chronic kidney disease, stage 3"),
    ("C34.90", "Malignant neoplasm of unspecified part of bronchus or lung"),
    ("Z79.899","Other long term (current) drug therapy"),
    ("K21.0",  "Gastro-esophageal reflux disease with esophagitis"),
]

PROCEDURE_CODES = [
    "99213", "99214", "99215", "99232", "93000",
    "71046", "80053", "85025", "36415", "97110"
]

PROVIDERS = [f"PROV{str(i).zfill(4)}" for i in range(1, 51)]
FACILITIES = [f"FAC{str(i).zfill(3)}" for i in range(1, 21)]
SOURCE_SYSTEMS = ["EHR_EPIC", "EHR_CERNER", "CLAIMS_SYSTEM", "LAB_LIS", "RADIOLOGY_RIS"]
INSURANCE_TYPES = ["Medicare", "Medicaid", "BlueCross", "Aetna", "UnitedHealth", "Cigna"]

REGIONS = {
    "NE": ["NY", "MA", "CT", "NJ", "PA"],
    "SE": ["FL", "GA", "NC", "SC", "TN"],
    "MW": ["IL", "OH", "MI", "IN", "WI"],
    "SW": ["TX", "AZ", "NM", "NV", "CO"],
    "W":  ["CA", "WA", "OR", "ID", "UT"],
}
STATES = [s for states in REGIONS.values() for s in states]


# ─── Synthetic Record Generator ───────────────────────────────────────────────

def random_date(start_year: int = 1940, end_year: int = 2000) -> str:
    start = date(start_year, 1, 1)
    end   = date(end_year, 12, 31)
    return (start + timedelta(days=random.randint(0, (end - start).days))).isoformat()


def random_timestamp(days_back: int = 365) -> str:
    ts = datetime.utcnow() - timedelta(
        days=random.randint(0, days_back),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59),
    )
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def generate_patient_record() -> dict:
    """Generate a single synthetic patient encounter record."""
    diag_code, diag_desc = random.choice(DIAGNOSIS_CODES)
    admission  = datetime.utcnow() - timedelta(days=random.randint(1, 730))
    los_days   = random.choices([1, 2, 3, 5, 7, 14, 30], weights=[30, 25, 20, 10, 8, 5, 2])[0]
    discharge  = admission + timedelta(days=los_days)
    state      = random.choice(STATES)
    zip_code   = f"{random.randint(10000, 99999)}"

    claim_amount = round(
        random.lognormvariate(mu=8.5, sigma=1.2), 2  # realistic skewed distribution
    )
    claim_amount = min(max(claim_amount, 50.0), 500_000.0)

    return {
        "patient_id":          str(uuid.uuid4()),
        "first_name":          random.choice(FIRST_NAMES),
        "last_name":           random.choice(LAST_NAMES),
        "date_of_birth":       random_date(1935, 2005),
        "ssn":                 f"{random.randint(100,999)}-{random.randint(10,99)}-{random.randint(1000,9999)}",
        "email":               f"patient{random.randint(1000,9999)}@example-synthetic.com",
        "phone_number":        f"+1-{random.randint(200,999)}-{random.randint(200,999)}-{random.randint(1000,9999)}",
        "address":             f"{random.randint(1,9999)} Synthetic St, {state}",
        "zip_code":            zip_code,
        "mrn":                 f"MRN{random.randint(100000, 999999)}",
        "insurance_id":        f"INS-{uuid.uuid4().hex[:12].upper()}",
        "insurance_type":      random.choice(INSURANCE_TYPES),
        "diagnosis_code":      diag_code,
        "diagnosis_description": diag_desc,
        "procedure_code":      random.choice(PROCEDURE_CODES),
        "provider_id":         random.choice(PROVIDERS),
        "facility_id":         random.choice(FACILITIES),
        "admission_date":      admission.strftime("%Y-%m-%d"),
        "discharge_date":      discharge.strftime("%Y-%m-%d"),
        "length_of_stay_days": los_days,
        "claim_amount":        claim_amount,
        "insurance_approved":  random.random() > 0.12,   # 88% approval rate
        "source_system":       random.choice(SOURCE_SYSTEMS),
        "event_timestamp":     random_timestamp(days_back=365),
        "_synthetic":          True,   # mark as synthetic for testing
    }


def record_stream(n: int) -> Generator[dict, None, None]:
    for _ in range(n):
        yield generate_patient_record()


# ─── Writers ──────────────────────────────────────────────────────────────────

def write_local(records: list[dict], output_dir: str, compress: bool = True) -> None:
    os.makedirs(output_dir, exist_ok=True)
    ts   = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    ext  = "ndjson.gz" if compress else "ndjson"
    path = os.path.join(output_dir, f"patient_records_{ts}.{ext}")

    if compress:
        with gzip.open(path, "wt", encoding="utf-8") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")
    else:
        with open(path, "w") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")

    print(f"✅ Wrote {len(records):,} records → {path}")


def write_s3(records: list[dict], bucket: str, prefix: str) -> None:
    s3 = boto3.client("s3")
    ts  = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    key = f"{prefix}/year={datetime.utcnow().year}/month={datetime.utcnow().month:02d}/{ts}.ndjson"
    body = "\n".join(json.dumps(r) for r in records)
    s3.put_object(
        Bucket=bucket, Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
        ServerSideEncryption="AES256",
    )
    print(f"✅ Uploaded {len(records):,} records → s3://{bucket}/{key}")


# ─── CLI ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Synthetic Patient Data Generator (HIPAA-safe)")
    parser.add_argument("--records",    type=int, default=1000,        help="Number of records to generate")
    parser.add_argument("--output",     type=str, default="./data/raw", help="Local output directory")
    parser.add_argument("--s3-bucket",  type=str, default="",          help="S3 bucket (optional)")
    parser.add_argument("--s3-prefix",  type=str, default="patient-records", help="S3 key prefix")
    parser.add_argument("--no-compress", action="store_true",           help="Disable gzip compression")
    args = parser.parse_args()

    print(f"Generating {args.records:,} synthetic patient records …")
    records = list(record_stream(args.records))

    if args.s3_bucket:
        write_s3(records, args.s3_bucket, args.s3_prefix)
    else:
        write_local(records, args.output, compress=not args.no_compress)

    # Print sample
    print("\n─── Sample Record (first 1) ───")
    print(json.dumps(records[0], indent=2))


if __name__ == "__main__":
    main()
