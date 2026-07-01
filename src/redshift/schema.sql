-- ============================================================================
-- schema.sql — Redshift Healthcare Data Warehouse Schema
-- Optimized with distribution keys, sort keys, and compression
-- ============================================================================

-- Enable query result caching
SET enable_result_cache_for_session TO ON;

-- ─── Schemas ─────────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS clinical;
CREATE SCHEMA IF NOT EXISTS reporting;
CREATE SCHEMA IF NOT EXISTS audit;

-- ─── clinical.dim_provider ───────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS clinical.dim_provider (
    provider_key        BIGINT IDENTITY(1,1) NOT NULL,
    provider_id         VARCHAR(64)   NOT NULL ENCODE lzo,
    provider_name       VARCHAR(256)           ENCODE lzo,
    provider_type       VARCHAR(64)            ENCODE bytedict,
    specialty           VARCHAR(128)           ENCODE lzo,
    facility_id         VARCHAR(64)            ENCODE lzo,
    facility_name       VARCHAR(256)           ENCODE lzo,
    region              VARCHAR(64)            ENCODE bytedict,
    state               CHAR(2)                ENCODE bytedict,
    cms_certification   BOOLEAN     DEFAULT FALSE,
    effective_date      DATE        NOT NULL,
    expiry_date         DATE,
    is_current          BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMP   DEFAULT GETDATE(),
    updated_at          TIMESTAMP   DEFAULT GETDATE(),
    PRIMARY KEY (provider_key)
)
DISTSTYLE ALL           -- small dim table, broadcast to all nodes
SORTKEY (provider_id);

-- ─── clinical.dim_diagnosis ──────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS clinical.dim_diagnosis (
    diagnosis_key       BIGINT IDENTITY(1,1) NOT NULL,
    diagnosis_code      VARCHAR(20)   NOT NULL ENCODE lzo,
    code_type           VARCHAR(10)            ENCODE bytedict,  -- ICD10, CPT, SNOMED
    description         VARCHAR(512)           ENCODE lzo,
    category            VARCHAR(128)           ENCODE bytedict,
    major_category      VARCHAR(64)            ENCODE bytedict,
    chronic_indicator   BOOLEAN     DEFAULT FALSE,
    cms_hcc_category    VARCHAR(32)            ENCODE bytedict,
    PRIMARY KEY (diagnosis_key)
)
DISTSTYLE ALL
SORTKEY (diagnosis_code);

-- ─── clinical.dim_date ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS clinical.dim_date (
    date_key        INTEGER     NOT NULL,   -- YYYYMMDD
    full_date       DATE        NOT NULL,
    year            SMALLINT    NOT NULL,
    quarter         SMALLINT    NOT NULL,
    month           SMALLINT    NOT NULL,
    month_name      VARCHAR(12) NOT NULL    ENCODE bytedict,
    week_of_year    SMALLINT    NOT NULL,
    day_of_week     SMALLINT    NOT NULL,
    day_name        VARCHAR(12) NOT NULL    ENCODE bytedict,
    is_weekend      BOOLEAN     NOT NULL,
    is_holiday      BOOLEAN     NOT NULL DEFAULT FALSE,
    fiscal_year     SMALLINT,
    fiscal_quarter  SMALLINT,
    PRIMARY KEY (date_key)
)
DISTSTYLE ALL
SORTKEY (date_key);

-- ─── clinical.fact_patient_encounters ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS clinical.fact_patient_encounters (
    encounter_key           BIGINT IDENTITY(1,1) NOT NULL,
    patient_id_token        VARCHAR(64)   NOT NULL ENCODE lzo,   -- SHA-256 of real ID (HIPAA)
    provider_key            BIGINT        NOT NULL,
    diagnosis_key           BIGINT        NOT NULL,
    admission_date_key      INTEGER       NOT NULL,
    discharge_date_key      INTEGER,
    procedure_code          VARCHAR(20)            ENCODE lzo,
    claim_amount            DECIMAL(15,2),
    claim_bucket            VARCHAR(16)            ENCODE bytedict,
    insurance_approved      BOOLEAN,
    length_of_stay_days     SMALLINT,
    dob_year                SMALLINT,
    zip_prefix              CHAR(3)                ENCODE bytedict,
    readmission_risk_tier   VARCHAR(8)             ENCODE bytedict,
    source_system           VARCHAR(64)            ENCODE bytedict,
    etl_run_timestamp       TIMESTAMP,
    created_at              TIMESTAMP   DEFAULT GETDATE(),
    PRIMARY KEY (encounter_key),
    FOREIGN KEY (provider_key)        REFERENCES clinical.dim_provider  (provider_key),
    FOREIGN KEY (diagnosis_key)       REFERENCES clinical.dim_diagnosis (diagnosis_key),
    FOREIGN KEY (admission_date_key)  REFERENCES clinical.dim_date      (date_key)
)
DISTKEY (patient_id_token)      -- distribute by patient for co-location
SORTKEY (admission_date_key, provider_key)
ENCODE AUTO;

-- ─── clinical.fact_readmissions ──────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS clinical.fact_readmissions (
    readmission_key         BIGINT IDENTITY(1,1),
    patient_id_token        VARCHAR(64)   NOT NULL ENCODE lzo,
    readmission_date_key    INTEGER       NOT NULL,
    original_discharge_key  INTEGER,
    days_since_discharge    SMALLINT,
    is_30day_readmission    BOOLEAN,
    primary_diagnosis_key   BIGINT,
    readmission_reason      VARCHAR(256)           ENCODE lzo,
    claim_amount            DECIMAL(15,2),
    created_at              TIMESTAMP   DEFAULT GETDATE(),
    PRIMARY KEY (readmission_key)
)
DISTKEY (patient_id_token)
SORTKEY (readmission_date_key)
ENCODE AUTO;

-- ─── reporting.provider_monthly_kpis ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS reporting.provider_monthly_kpis (
    kpi_key             BIGINT IDENTITY(1,1),
    provider_id         VARCHAR(64)   NOT NULL ENCODE lzo,
    facility_id         VARCHAR(64)            ENCODE lzo,
    year                SMALLINT      NOT NULL,
    month               SMALLINT      NOT NULL,
    total_patients      INTEGER,
    unique_patients     INTEGER,
    avg_claim_amount    DECIMAL(12,2),
    total_claims        DECIMAL(18,2),
    avg_los_days        DECIMAL(6,2),
    median_los_days     DECIMAL(6,2),
    p90_los_days        DECIMAL(6,2),
    claim_approval_rate DECIMAL(5,2),
    readmission_rate    DECIMAL(5,2),
    refreshed_at        TIMESTAMP   DEFAULT GETDATE(),
    PRIMARY KEY (kpi_key)
)
DISTSTYLE EVEN
SORTKEY (year, month, provider_id);

-- ─── audit.data_lineage ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS audit.data_lineage (
    lineage_id          VARCHAR(64)   NOT NULL,
    source_table        VARCHAR(256)  NOT NULL ENCODE lzo,
    target_table        VARCHAR(256)  NOT NULL ENCODE lzo,
    etl_job_name        VARCHAR(256)            ENCODE lzo,
    run_timestamp       TIMESTAMP     NOT NULL,
    records_read        BIGINT,
    records_written     BIGINT,
    records_rejected    BIGINT,
    status              VARCHAR(16)             ENCODE bytedict,
    error_message       VARCHAR(1024)           ENCODE lzo,
    duration_seconds    INTEGER,
    PRIMARY KEY (lineage_id)
)
DISTSTYLE EVEN
SORTKEY (run_timestamp);
