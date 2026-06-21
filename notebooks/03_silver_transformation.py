# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Silver Transformation: Dedup + Anomaly Flagging
# MAGIC
# MAGIC **Purpose:** Read from `bronze_sensors`, remove duplicate readings, flag
# MAGIC (not silently drop) extreme anomalies, and write a clean, analysis-ready
# MAGIC `silver_sensors` table.
# MAGIC
# MAGIC **Run model:** Triggered hourly by Airflow (`databricks_iot_orchestration.py`),
# MAGIC NOT continuous. This is a deliberate architectural choice — see
# MAGIC `docs/01_architecture_overview.md` for the full rationale.
# MAGIC
# MAGIC ### Why flag, not drop
# MAGIC A reading with `temperature_c = -8` is physically impossible for this motor,
# MAGIC but silently deleting it destroys information: it might indicate the sensor
# MAGIC itself is failing, which is operationally important to know. We mark it
# MAGIC `is_anomaly = true` with a reason, and let Gold decide how to treat it in
# MAGIC aggregates (typically: excluded from averages, but counted in fault stats).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration

# COMMAND ----------

BRONZE_TABLE = "workspace.default.bronze_sensors"
SILVER_TABLE = "workspace.default.silver_sensors"

# Physically plausible ranges for the simulated IntelliAmp device.
# Anything outside these bounds is flagged as an anomaly rather than dropped.
TEMP_MIN_C, TEMP_MAX_C             = 0.0, 100.0
CURRENT_MIN_A, CURRENT_MAX_A       = 0.0, 50.0
VIBRATION_MIN_HZ, VIBRATION_MAX_HZ = 0.0, 100.0

spark.conf.set("spark.sql.shuffle.partitions", 64)
spark.conf.set("spark.sql.adaptive.enabled", "true")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read Bronze (incremental via watermark on `_ingest_timestamp`)
# MAGIC
# MAGIC Since Silver runs hourly while Bronze ingests continuously, we only need
# MAGIC to (re)process rows ingested since the **last successful Silver run** —
# MAGIC reprocessing the entire Bronze table every hour would get more expensive
# MAGIC as the table grows. We track the watermark via a simple max-timestamp
# MAGIC lookup against the existing Silver table (a common, simple pattern for
# MAGIC incremental batch — no separate state store needed).
# MAGIC
# MAGIC **Note on idempotency:** because we re-derive `silver_sensors` using a
# MAGIC dedup key of `(sensor_id, event_timestamp)`, even if this notebook
# MAGIC accidentally reprocesses some overlapping Bronze rows, the dedup step
# MAGIC below ensures no duplicate rows land in Silver. This makes the job safe
# MAGIC to retry after a failure — a key property Airflow's retry logic depends on.

# COMMAND ----------

silver_table_exists = spark.catalog.tableExists(SILVER_TABLE)

if silver_table_exists:
    last_watermark = (
        spark.table(SILVER_TABLE)
        .agg(F.max("_silver_processed_at"))
        .collect()[0][0]
    )
    print(f"Last Silver watermark: {last_watermark}")
    bronze_incremental = spark.table(BRONZE_TABLE).filter(F.col("_ingest_timestamp") > F.lit(last_watermark))
else:
    print("No existing Silver table -- processing full Bronze history (first run).")
    bronze_incremental = spark.table(BRONZE_TABLE)

bronze_count = bronze_incremental.count()
print(f"Bronze rows to process this run: {bronze_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Deduplicate — `ROW_NUMBER() OVER (PARTITION BY sensor_id, event_timestamp)`
# MAGIC
# MAGIC At-least-once delivery from Kafka (the standard guarantee, traded off
# MAGIC against the complexity of exactly-once) means the same reading can
# MAGIC legitimately arrive in Bronze more than once after a producer retry or a
# MAGIC consumer restart. We dedupe on the natural key `(sensor_id, event_timestamp)`
# MAGIC — two readings from the same sensor at the same instant are the same
# MAGIC reading by definition for this domain.
# MAGIC
# MAGIC **Tie-break rule:** keep the row with the highest `kafka_offset` — the
# MAGIC most recently written copy, in case of any payload drift between retries.

# COMMAND ----------

dedup_window = (
    Window
    .partitionBy("sensor_id", "event_timestamp")
    .orderBy(F.col("kafka_offset").desc())
)

deduped = (
    bronze_incremental
    .withColumn("_rn", F.row_number().over(dedup_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

dedup_removed = bronze_count - deduped.count()
print(f"Duplicate rows removed: {dedup_removed:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Flag anomalies (do not drop)
# MAGIC
# MAGIC Each anomaly type gets its own boolean flag plus a consolidated
# MAGIC `anomaly_reason` for quick filtering. A row can have multiple flags true
# MAGIC at once (e.g. both a temperature spike AND a device error code).

# COMMAND ----------

silver_batch = (
    deduped
    .withColumn("is_temp_anomaly",
        (F.col("temperature_c") < TEMP_MIN_C) | (F.col("temperature_c") > TEMP_MAX_C))
    .withColumn("is_current_anomaly",
        (F.col("current_draw_amps") < CURRENT_MIN_A) | (F.col("current_draw_amps") > CURRENT_MAX_A))
    .withColumn("is_vibration_missing", F.col("vibration_hz").isNull())
    .withColumn("is_vibration_anomaly",
        F.col("vibration_hz").isNotNull() &
        ((F.col("vibration_hz") < VIBRATION_MIN_HZ) | (F.col("vibration_hz") > VIBRATION_MAX_HZ)))
    .withColumn("is_device_error", F.col("error_code") != 0)

    .withColumn("is_anomaly",
        F.col("is_temp_anomaly") | F.col("is_current_anomaly") |
        F.col("is_vibration_anomaly") | F.col("is_device_error"))

    .withColumn("anomaly_reason",
        F.when(F.col("is_temp_anomaly"),       F.lit("temperature_out_of_range"))
         .when(F.col("is_current_anomaly"),    F.lit("current_out_of_range"))
         .when(F.col("is_vibration_anomaly"),  F.lit("vibration_out_of_range"))
         .when(F.col("is_device_error"),       F.lit("device_error_code"))
         .otherwise(F.lit(None)))

    # Cleaned values for safe aggregation in Gold: anomalous readings excluded
    # from the "clean" columns but preserved in the raw columns for audit.
    .withColumn("temperature_c_clean",
        F.when(~F.col("is_temp_anomaly"), F.col("temperature_c")))
    .withColumn("current_draw_amps_clean",
        F.when(~F.col("is_current_anomaly"), F.col("current_draw_amps")))
    .withColumn("vibration_hz_clean",
        F.when(~F.col("is_vibration_anomaly"), F.col("vibration_hz")))

    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("silver_batch schema:")
silver_batch.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write to Silver — MERGE for idempotent upsert
# MAGIC
# MAGIC We use a Delta `MERGE` keyed on `(sensor_id, event_timestamp)` rather than
# MAGIC a plain append. This makes the notebook **safe to re-run** (important for
# MAGIC Airflow retries): if a prior run partially succeeded and Airflow retries
# MAGIC the task, MERGE won't create duplicate rows — it will simply re-match and
# MAGIC update the same keys.

# COMMAND ----------

from delta.tables import DeltaTable

if spark.catalog.tableExists(SILVER_TABLE):
    silver_delta = DeltaTable.forName(spark, SILVER_TABLE)
    (
        silver_delta.alias("tgt")
        .merge(
            silver_batch.alias("src"),
            "tgt.sensor_id = src.sensor_id AND tgt.event_timestamp = src.event_timestamp"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"MERGE complete into {SILVER_TABLE}")
else:
    (
        silver_batch.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(SILVER_TABLE)
    )
    print(f"Created {SILVER_TABLE} (first run)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Summary

# COMMAND ----------

summary = spark.sql(f"""
    SELECT
        COUNT(*)                                                    AS total_rows,
        SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)                  AS anomaly_rows,
        ROUND(100.0 * SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) / COUNT(*), 2) AS anomaly_pct,
        SUM(CASE WHEN is_temp_anomaly THEN 1 ELSE 0 END)             AS temp_anomalies,
        SUM(CASE WHEN is_current_anomaly THEN 1 ELSE 0 END)          AS current_anomalies,
        SUM(CASE WHEN is_vibration_missing THEN 1 ELSE 0 END)        AS missing_vibration,
        SUM(CASE WHEN is_device_error THEN 1 ELSE 0 END)             AS device_errors
    FROM {SILVER_TABLE}
""")
display(summary)

print("=" * 60)
print("SILVER TRANSFORMATION COMPLETE")
print(f"  Bronze rows processed this run: {bronze_count:,}")
print(f"  Duplicates removed:             {dedup_removed:,}")
print(f"  Silver table:                   {SILVER_TABLE}")
print("=" * 60)
print()
print("Next: run 04_gold_aggregates.py (triggered hourly by Airflow)")
