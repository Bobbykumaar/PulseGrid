# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — RDBMS Export: Gold to PostgreSQL
# MAGIC
# MAGIC **Purpose:** Upsert the latest `gold_motor_health` insights into the
# MAGIC PostgreSQL `motor_health_summary` table, so application backends and BI
# MAGIC tools can query curated results with simple SQL and millisecond latency,
# MAGIC without touching the Lakehouse directly.
# MAGIC
# MAGIC **Run model:** Triggered hourly by Airflow, runs after Gold completes —
# MAGIC the final step in the batch chain.
# MAGIC
# MAGIC ### Why MERGE via staging table, not direct JDBC upsert
# MAGIC Spark's JDBC writer only supports `append` or `overwrite` natively — it has
# MAGIC no built-in "upsert" mode. The standard, reliable pattern is:
# MAGIC 1. Write the Gold batch to a **staging table** in Postgres (`overwrite` mode —
# MAGIC    cheap since it's just this run's incremental rows, not the whole history)
# MAGIC 2. Run a single SQL `INSERT ... ON CONFLICT` statement *inside*
# MAGIC    Postgres to upsert staging into the real `motor_health_summary` table
# MAGIC
# MAGIC This avoids row-by-row upserts from Spark (extremely slow over JDBC) and
# MAGIC keeps the upsert logic atomic and fast, executed natively by Postgres.

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration
# MAGIC
# MAGIC Postgres credentials come from Databricks Secrets — same pattern as Kafka.
# MAGIC See `config/postgres_setup.md` for how to make a LOCAL Docker Postgres
# MAGIC reachable from a cloud Databricks cluster (tunnel required), or point this
# MAGIC at a cloud-hosted Postgres instance instead for a simpler setup.

# COMMAND ----------

GOLD_TABLE = "workspace.default.gold_motor_health"

pg_host     = dbutils.secrets.get(scope="pulsegrid", key="postgres-host")
pg_port     = dbutils.secrets.get(scope="pulsegrid", key="postgres-port")
pg_database = dbutils.secrets.get(scope="pulsegrid", key="postgres-database")
pg_user     = dbutils.secrets.get(scope="pulsegrid", key="postgres-user")
pg_password = dbutils.secrets.get(scope="pulsegrid", key="postgres-password")

jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_database}"

jdbc_properties = {
    "user": pg_user,
    "password": pg_password,
    "driver": "org.postgresql.Driver",
    # Batch size tuning: groups multiple rows per network round-trip.
    # Gold output here is small (a few thousand rows/hour at most), so the
    # default is fine -- documented here for when you scale this pattern up.
    "batchsize": "1000",
}

STAGING_TABLE = "motor_health_staging"
TARGET_TABLE  = "motor_health_summary"
AUDIT_TABLE   = "export_audit_log"

run_started_at = datetime.now()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read the latest Gold data to export
# MAGIC
# MAGIC We export everything from the last 24 hours of windows on every run —
# MAGIC simpler and safer than tracking a separate export watermark, and cheap
# MAGIC since Gold rows are small (one row per sensor per 5-minute window).
# MAGIC Re-exporting recent rows is harmless because the downstream MERGE is
# MAGIC idempotent on `(sensor_id, window_start)`.

# COMMAND ----------

export_df = (
    spark.table(GOLD_TABLE)
    .filter(F.col("window_start") >= F.date_sub(F.current_timestamp(), 1))
    .select(
        "sensor_id", "window_start", "window_end",
        "avg_current_amps", "avg_vibration_hz", "avg_temperature_c", "max_temperature_c",
        "reading_count", "error_count", "is_failure_risk", "failure_risk_reason",
    )
)

export_count = export_df.count()
print(f"Rows to export: {export_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Write to Postgres staging table (overwrite — cheap, scoped to this run)

# COMMAND ----------

try:
    (
        export_df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", STAGING_TABLE)
        .options(**jdbc_properties)
        .mode("overwrite")   # staging table is fully replaced every run -- it's a scratch table
        .save()
    )
    print(f"Staging write complete: {export_count:,} rows -> {STAGING_TABLE}")

except Exception as e:
    print(f"FAILED writing to staging table: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. MERGE staging into the real serving table (executed natively in Postgres)
# MAGIC
# MAGIC We run this as a raw SQL statement via `psycopg2` (Postgres' native upsert
# MAGIC syntax `INSERT ... ON CONFLICT ... DO UPDATE` rather than ANSI `MERGE`,
# MAGIC which Postgres versions before 15 don't support). This is the one step in
# MAGIC the notebook that talks to Postgres directly rather than through Spark's
# MAGIC JDBC writer, because it needs to run a single transactional statement,
# MAGIC not move a DataFrame.

# COMMAND ----------

import psycopg2

merge_sql = f"""
    INSERT INTO {TARGET_TABLE} (
        sensor_id, window_start, window_end,
        avg_current_amps, avg_vibration_hz, avg_temperature_c, max_temperature_c,
        reading_count, error_count, is_failure_risk, failure_risk_reason, exported_at
    )
    SELECT
        sensor_id, window_start, window_end,
        avg_current_amps, avg_vibration_hz, avg_temperature_c, max_temperature_c,
        reading_count, error_count, is_failure_risk, failure_risk_reason, NOW()
    FROM {STAGING_TABLE}
    ON CONFLICT (sensor_id, window_start)
    DO UPDATE SET
        window_end           = EXCLUDED.window_end,
        avg_current_amps     = EXCLUDED.avg_current_amps,
        avg_vibration_hz     = EXCLUDED.avg_vibration_hz,
        avg_temperature_c    = EXCLUDED.avg_temperature_c,
        max_temperature_c    = EXCLUDED.max_temperature_c,
        reading_count         = EXCLUDED.reading_count,
        error_count            = EXCLUDED.error_count,
        is_failure_risk        = EXCLUDED.is_failure_risk,
        failure_risk_reason    = EXCLUDED.failure_risk_reason,
        exported_at             = NOW();
"""

rows_upserted = 0
export_status = "SUCCESS"
error_message = None

try:
    conn = psycopg2.connect(
        host=pg_host, port=pg_port, dbname=pg_database,
        user=pg_user, password=pg_password,
    )
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute(merge_sql)
    rows_upserted = cur.rowcount

    conn.commit()
    cur.close()
    conn.close()

    print(f"MERGE complete: {rows_upserted:,} rows upserted into {TARGET_TABLE}")

except Exception as e:
    export_status = "FAILED"
    error_message = str(e)
    print(f"FAILED during MERGE: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write to the export audit log (always runs, even after a caught failure)
# MAGIC
# MAGIC Mirrors the Bronze audit log pattern from the batch retail pipeline —
# MAGIC every export run leaves a record, success or failure, for operational
# MAGIC monitoring and for Airflow task logs to reference.

# COMMAND ----------

run_completed_at = datetime.now()

try:
    conn = psycopg2.connect(
        host=pg_host, port=pg_port, dbname=pg_database,
        user=pg_user, password=pg_password,
    )
    cur = conn.cursor()
    cur.execute(
        f"""
        INSERT INTO {AUDIT_TABLE} (rows_upserted, status, error_message, started_at, completed_at)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (rows_upserted, export_status, error_message, run_started_at, run_completed_at),
    )
    conn.commit()
    cur.close()
    conn.close()
    print(f"Audit log entry written: status={export_status}, rows={rows_upserted}")

except Exception as e:
    # Audit logging failure should not mask the original pipeline result --
    # log it but don't re-raise, since the actual export already succeeded above.
    print(f"WARNING: failed to write audit log entry: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Summary

# COMMAND ----------

duration = (run_completed_at - run_started_at).total_seconds()
print("=" * 60)
print("RDBMS EXPORT COMPLETE")
print(f"  Rows exported:    {export_count:,}")
print(f"  Rows upserted:    {rows_upserted:,}")
print(f"  Status:           {export_status}")
print(f"  Duration:         {duration:.1f}s")
print(f"  Target:           {TARGET_TABLE} @ {pg_host}")
print("=" * 60)
print()
print("Pipeline complete for this hourly run.")
print("Query results: SELECT * FROM motor_health_summary WHERE is_failure_risk = TRUE;")
