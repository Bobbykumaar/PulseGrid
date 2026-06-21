-- init-pulsegrid-db.sql
--
-- Runs automatically on first container start (docker-entrypoint-initdb.d convention).
-- Creates a SECOND database inside the same Postgres instance, separate from
-- Airflow's own metadata DB, to act as the PulseGrid serving layer.
--
-- Why a separate database rather than reusing "airflow"?
-- Keeps orchestration metadata (DAG runs, task state) and business/serving data
-- (motor health summaries) cleanly isolated — standard practice, avoids
-- accidental schema collisions, and lets you back up / scale them independently.

CREATE DATABASE pulsegrid;

\connect pulsegrid;

CREATE TABLE IF NOT EXISTS motor_health_summary (
    sensor_id           VARCHAR(50)     NOT NULL,
    window_start        TIMESTAMP       NOT NULL,
    window_end          TIMESTAMP       NOT NULL,
    avg_current_amps    NUMERIC(10,3),
    avg_vibration_hz    NUMERIC(10,3),
    avg_temperature_c   NUMERIC(10,3),
    max_temperature_c   NUMERIC(10,3),
    reading_count        INTEGER,
    error_count           INTEGER,
    is_failure_risk      BOOLEAN         DEFAULT FALSE,
    failure_risk_reason  VARCHAR(255),
    exported_at           TIMESTAMP       DEFAULT NOW(),
    PRIMARY KEY (sensor_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_motor_health_window
    ON motor_health_summary (window_start DESC);

CREATE INDEX IF NOT EXISTS idx_motor_health_risk
    ON motor_health_summary (is_failure_risk)
    WHERE is_failure_risk = TRUE;

-- Operational table: tracks every export run from 05_rdbms_export.py
CREATE TABLE IF NOT EXISTS export_audit_log (
    export_id       SERIAL PRIMARY KEY,
    rows_upserted    INTEGER,
    status            VARCHAR(20),
    error_message    TEXT,
    started_at        TIMESTAMP,
    completed_at      TIMESTAMP
);

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO airflow;
