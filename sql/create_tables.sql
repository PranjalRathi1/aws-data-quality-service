-- Run history tables for the data quality service (PostgreSQL).
-- "IF NOT EXISTS" makes this script safe to run many times.

-- One row per pipeline run (one month ingested once)
CREATE TABLE IF NOT EXISTS runs (
    run_id          TEXT PRIMARY KEY,
    year            INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    source_file     TEXT NOT NULL,
    raw_rows        INTEGER,
    dropped_rows    INTEGER,
    row_count       INTEGER,
    column_count    INTEGER,
    duplicate_rows  INTEGER,
    status          TEXT NOT NULL,
    started_at      TIMESTAMP NOT NULL DEFAULT now()
);

-- One row per column per run: type, nulls and numeric stats
CREATE TABLE IF NOT EXISTS column_profiles (
    id            SERIAL PRIMARY KEY,
    run_id        TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    column_name   TEXT NOT NULL,
    data_type     TEXT NOT NULL,
    null_count    INTEGER NOT NULL,
    null_rate     DOUBLE PRECISION NOT NULL,
    min_value     DOUBLE PRECISION,
    max_value     DOUBLE PRECISION,
    mean_value    DOUBLE PRECISION,
    median_value  DOUBLE PRECISION
);

-- One row per rule per run: how many rows failed the rule
CREATE TABLE IF NOT EXISTS rule_results (
    id           SERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    rule_name    TEXT NOT NULL,
    failed_rows  INTEGER NOT NULL,
    failed_rate  DOUBLE PRECISION NOT NULL
);

-- Problems found by detection (schema drift, row-count anomaly, null spike)
CREATE TABLE IF NOT EXISTS alerts (
    id           SERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    alert_type   TEXT NOT NULL,
    severity     TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    column_name  TEXT,
    message      TEXT NOT NULL,
    created_at   TIMESTAMP NOT NULL DEFAULT now()
);

-- One row per Athena query: how much data it scanned (Athena price = USD 5 per TB scanned)
CREATE TABLE IF NOT EXISTS athena_queries (
    id                  SERIAL PRIMARY KEY,
    run_id              TEXT REFERENCES runs(run_id) ON DELETE CASCADE,  -- NULL for report queries
    query_name          TEXT NOT NULL,
    query_execution_id  TEXT NOT NULL,
    bytes_scanned       BIGINT NOT NULL,
    execution_ms        INTEGER,
    created_at          TIMESTAMP NOT NULL DEFAULT now()
);
