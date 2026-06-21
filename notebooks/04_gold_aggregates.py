# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Gold Aggregates: 5-Minute Windows + Failure Risk Flagging
# MAGIC
# MAGIC **Purpose:** Compute 5-minute tumbling-window averages per sensor from
# MAGIC `silver_sensors`, flag windows that look like an emerging motor failure,
# MAGIC and optimize the output table with `Z-ORDER BY (sensor_id, window_start)`.
# MAGIC
# MAGIC **Run model:** Triggered hourly by Airflow, runs after Silver completes.

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration

# COMMAND ----------

SILVER_TABLE = "workspace.default.silver_sensors"
GOLD_TABLE   = "workspace.default.gold_motor_health"

WINDOW_DURATION = "5 minutes"

# Simple, explainable failure-risk heuristic for this learning project:
# a window is "at risk" if it shows a SUSTAINED problem, not a single blip.
TEMP_RISK_THRESHOLD_C       = 85.0   # average temp this high over 5 min is concerning
CURRENT_RISK_THRESHOLD_A    = 14.0   # sustained high current draw
ERROR_RATE_RISK_THRESHOLD   = 0.20   # >20% of readings in the window had a device error

spark.conf.set("spark.sql.shuffle.partitions", 64)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read Silver — incremental, same watermark pattern as 03

# COMMAND ----------

gold_table_exists = spark.catalog.tableExists(GOLD_TABLE)

if gold_table_exists:
    last_watermark = (
        spark.table(GOLD_TABLE)
        .agg(F.max("_gold_processed_at"))
        .collect()[0][0]
    )
    print(f"Last Gold watermark: {last_watermark}")
    silver_incremental = spark.table(SILVER_TABLE).filter(F.col("_silver_processed_at") > F.lit(last_watermark))
else:
    print("No existing Gold table -- processing full Silver history (first run).")
    silver_incremental = spark.table(SILVER_TABLE)

silver_count = silver_incremental.count()
print(f"Silver rows to process this run: {silver_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. 5-minute tumbling window aggregation
# MAGIC
# MAGIC `F.window()` groups rows into fixed, non-overlapping 5-minute buckets based
# MAGIC on `event_timestamp`. We aggregate the **clean** columns (anomaly-excluded)
# MAGIC for the average/max metrics, but count anomalies and errors from the raw
# MAGIC flags — so a window's "average temperature" isn't distorted by a single
# MAGIC sensor glitch, while still surfacing how often glitches happened.
# MAGIC
# MAGIC **Note on watermarking for streaming vs. batch:** in a pure streaming
# MAGIC context, `F.window()` is normally paired with `.withWatermark()` to bound
# MAGIC how long Spark waits for late data before finalizing a window. Since this
# MAGIC notebook runs as a **batch** job (all relevant Silver data already
# MAGIC committed), no watermark is needed — windows are computed once over a
# MAGIC complete, static dataset.

# COMMAND ----------

windowed = (
    silver_incremental
    .groupBy(
        F.col("sensor_id"),
        F.window(F.col("event_timestamp"), WINDOW_DURATION).alias("window"),
    )
    .agg(
        F.round(F.avg("current_draw_amps_clean"), 3).alias("avg_current_amps"),
        F.round(F.avg("vibration_hz_clean"), 3).alias("avg_vibration_hz"),
        F.round(F.avg("temperature_c_clean"), 3).alias("avg_temperature_c"),
        F.round(F.max("temperature_c_clean"), 3).alias("max_temperature_c"),
        F.count("*").alias("reading_count"),
        F.sum(F.col("is_device_error").cast("int")).alias("error_count"),
        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
    )
    .withColumn("window_start", F.col("window.start"))
    .withColumn("window_end",   F.col("window.end"))
    .drop("window")

    .withColumn("error_rate", F.round(F.col("error_count") / F.col("reading_count"), 3))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Failure risk flagging
# MAGIC
# MAGIC A window is flagged `is_failure_risk = true` if ANY of the sustained
# MAGIC heuristics trip — this is intentionally simple (no ML model) to keep the
# MAGIC logic transparent for a learning project, but the column structure here
# MAGIC is exactly where a trained anomaly-detection model's prediction would
# MAGIC plug in later.

# COMMAND ----------

gold_batch = (
    windowed
    .withColumn("risk_high_temp",    F.col("avg_temperature_c") > TEMP_RISK_THRESHOLD_C)
    .withColumn("risk_high_current", F.col("avg_current_amps")  > CURRENT_RISK_THRESHOLD_A)
    .withColumn("risk_error_rate",   F.col("error_rate")        > ERROR_RATE_RISK_THRESHOLD)

    .withColumn("is_failure_risk",
        F.col("risk_high_temp") | F.col("risk_high_current") | F.col("risk_error_rate"))

    .withColumn("failure_risk_reason",
        F.when(F.col("risk_high_temp"),    F.lit("sustained_high_temperature"))
         .when(F.col("risk_high_current"), F.lit("sustained_high_current_draw"))
         .when(F.col("risk_error_rate"),   F.lit("elevated_device_error_rate"))
         .otherwise(F.lit(None)))

    .withColumn("_gold_processed_at", F.current_timestamp())

    .select("sensor_id", "window_start", "window_end",
            "avg_current_amps", "avg_vibration_hz", "avg_temperature_c", "max_temperature_c",
            "reading_count", "error_count", "anomaly_count", "error_rate",
            "is_failure_risk", "failure_risk_reason", "_gold_processed_at")
)

print(f"gold_batch window-rows: {gold_batch.count():,}")
at_risk = gold_batch.filter("is_failure_risk").count()
print(f"  -> {at_risk:,} windows flagged as failure risk")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write to Gold — MERGE keyed on `(sensor_id, window_start)`

# COMMAND ----------

from delta.tables import DeltaTable

if spark.catalog.tableExists(GOLD_TABLE):
    gold_delta = DeltaTable.forName(spark, GOLD_TABLE)
    (
        gold_delta.alias("tgt")
        .merge(
            gold_batch.alias("src"),
            "tgt.sensor_id = src.sensor_id AND tgt.window_start = src.window_start"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"MERGE complete into {GOLD_TABLE}")
else:
    (
        gold_batch.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(GOLD_TABLE)
    )
    print(f"Created {GOLD_TABLE} (first run)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Z-Order Optimization
# MAGIC
# MAGIC `gold_motor_health` is queried two ways in practice:
# MAGIC - "show me the recent history for sensor X" -> filters on `sensor_id`
# MAGIC - "show me everything in this time range" -> filters on `window_start`
# MAGIC
# MAGIC `ZORDER BY (sensor_id, window_start)` co-locates rows that share both
# MAGIC dimensions into the same files, so either filter pattern benefits from
# MAGIC Delta's data-skipping — without needing to partition by `sensor_id`
# MAGIC (which would create too many small partitions for only ~20 sensors).

# COMMAND ----------

spark.sql(f"OPTIMIZE {GOLD_TABLE} ZORDER BY (sensor_id, window_start)")
print(f"OPTIMIZE + ZORDER complete: {GOLD_TABLE} (sensor_id, window_start)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Preview: current failure-risk windows

# COMMAND ----------

display(
    spark.table(GOLD_TABLE)
    .filter("is_failure_risk")
    .orderBy(F.desc("window_start"))
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Summary

# COMMAND ----------

print("=" * 60)
print("GOLD AGGREGATION COMPLETE")
print(f"  Silver rows processed this run: {silver_count:,}")
print(f"  Gold table:                     {GOLD_TABLE}")
print(f"  Failure-risk windows (total):    {at_risk:,}")
print("=" * 60)
print()
print("Next: run 05_rdbms_export.py (triggered hourly by Airflow)")
