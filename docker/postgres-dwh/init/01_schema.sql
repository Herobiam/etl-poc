-- Target Postgres warehouse schemas and tables for goAML CTR reporting.
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS reporting;

-- Reference tables (populated from CSV)
CREATE TABLE IF NOT EXISTS reporting.customers (
    customer_id        INT PRIMARY KEY,
    full_name          TEXT NOT NULL,
    national_id        TEXT NOT NULL,
    risk_rating        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reporting.branches (
    branch_id          INT PRIMARY KEY,
    branch_name        TEXT NOT NULL,
    country_code       CHAR(2) NOT NULL
);

-- Reportable CTR transactions (amount >= threshold, normalised to NAD).
CREATE TABLE IF NOT EXISTS reporting.ctr_reportable (
    transaction_id     BIGINT      NOT NULL,
    logical_date       DATE        NOT NULL,
    customer_id        INT         NOT NULL,
    customer_name      TEXT,
    branch_id          INT         NOT NULL,
    branch_name        TEXT,
    country_code       CHAR(2),
    transaction_date   DATE        NOT NULL,
    amount_original    NUMERIC(18,2) NOT NULL,
    currency_original  CHAR(3)     NOT NULL,
    amount_nad         NUMERIC(18,2) NOT NULL,
    transaction_type   TEXT        NOT NULL,
    channel            TEXT        NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (transaction_id, logical_date)
);

CREATE INDEX IF NOT EXISTS ix_ctr_reportable_logical_date
    ON reporting.ctr_reportable (logical_date);

-- Pipeline audit log
CREATE TABLE IF NOT EXISTS reporting.pipeline_runs (
    run_id             TEXT PRIMARY KEY,
    dag_id             TEXT NOT NULL,
    logical_date       DATE NOT NULL,
    status             TEXT NOT NULL,
    rows_loaded        BIGINT,
    started_at         TIMESTAMPTZ NOT NULL,
    finished_at        TIMESTAMPTZ
);
