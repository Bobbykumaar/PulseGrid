# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Continuous Sensor Simulator (IntelliAmp Motor Monitor)
# MAGIC
# MAGIC **Purpose:** Continuously generate realistic, high-frequency industrial sensor
# MAGIC telemetry using Spark's built-in `rate` streaming source, and publish it to a
# MAGIC Kafka topic (`sensors.intelliamp`).
# MAGIC
# MAGIC **This notebook is designed to run as a CONTINUOUS Databricks Job** — see
# MAGIC `config/continuous_job_setup.md`. It is NOT triggered by Airflow.
# MAGIC
# MAGIC ### Why `rate` source instead of a Python loop?
# MAGIC `spark.readStream.format("rate")` is Spark's native synthetic streaming source:
# MAGIC it generates rows at a controlled, configurable rate (`rowsPerSecond`) using the
# MAGIC same Structured Streaming engine that processes real data — meaning the rest of
# MAGIC the pipeline can't tell the difference between this and a real IoT feed. A
# MAGIC Python `while True: time.sleep()` loop would NOT integrate with Spark's
# MAGIC checkpointing, backpressure, or fault-tolerance model.
# MAGIC
# MAGIC ### Simulated device: IntelliAmp Motor Health Monitor
# MAGIC | Field | Meaning |
# MAGIC |---|---|
# MAGIC | `sensor_id` | One of N simulated physical sensors (e.g. `INTELLIAMP-001`) |
# MAGIC | `timestamp` | Event time of the reading |
# MAGIC | `current_draw_amps` | Motor current draw — spikes can indicate mechanical strain |
# MAGIC | `vibration_hz` | Vibration frequency — drift indicates bearing wear |
# MAGIC | `temperature_c` | Motor housing temperature |
# MAGIC | `error_code` | Device-reported error flag (0 = OK) |
# MAGIC
# MAGIC ### Intentional anomalies (so Silver has real cleaning work to do)
# MAGIC - ~3% of readings: temperature spike (simulates overheating event)
# MAGIC - ~2% of readings: negative temperature (sensor glitch)
# MAGIC - ~2% of readings: null `vibration_hz` (dropped reading)
# MAGIC - ~1% of readings: `current_draw_amps` wildly out of physical range (sensor fault)
# MAGIC - ~4% of readings: non-zero `error_code` (genuine device-reported fault)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration

# COMMAND ----------

# ── Simulation parameters ────────────────────────────────────────────────────
ROWS_PER_SECOND = 50          # tune for your cluster -- 50/sec = realistic for ~10-20 physical sensors
N_SENSORS       = 20          # number of distinct simulated IntelliAmp devices
KAFKA_TOPIC     = "sensors.intelliamp"

# ── Kafka connection (SASL_SSL via Databricks Secrets) ──────────────────────
# See config/kafka_connection_setup.md for full setup instructions.
bootstrap_servers = dbutils.secrets.get(scope="pulsegrid", key="kafka-bootstrap-servers")
api_key            = dbutils.secrets.get(scope="pulsegrid", key="kafka-api-key")
api_secret         = dbutils.secrets.get(scope="pulsegrid", key="kafka-api-secret")

kafka_options = {
    "kafka.bootstrap.servers": bootstrap_servers,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    ),
}

CHECKPOINT_PATH = "/Volumes/workspace/default/pulsegrid/checkpoints/sensor_simulator"

print(f"Simulating {N_SENSORS} sensors at {ROWS_PER_SECOND} rows/sec -> topic '{KAFKA_TOPIC}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Base stream — Spark's `rate` source
# MAGIC
# MAGIC Every row gets a monotonically increasing `value` and a `timestamp` —
# MAGIC we use `value` as a deterministic seed to derive sensor_id and all
# MAGIC readings, the same hash-expression technique used in the batch
# MAGIC retail-medallion-pipeline generator, just applied to a streaming
# MAGIC DataFrame instead of a batch one.

# COMMAND ----------

rate_stream = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", ROWS_PER_SECOND)
    .load()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Derive sensor readings from the rate stream
# MAGIC
# MAGIC All randomness is deterministic-per-row (hash of `value`), which keeps the
# MAGIC stream reproducible for debugging while still looking statistically random.

# COMMAND ----------

sensor_stream = (
    rate_stream
    .withColumn("_h1", (F.col("value") * 2654435761) % 100)
    .withColumn("_h2", (F.col("value") * 40503) % 100)
    .withColumn("_h3", (F.col("value") * 715827883) % 100)
    .withColumn("_h4", (F.col("value") * 2246822519) % 100)

    .withColumn("sensor_id",
        F.concat(F.lit("INTELLIAMP-"),
                  F.lpad((F.col("value") % N_SENSORS).cast("string"), 3, "0")))

    .withColumn("event_timestamp", F.col("timestamp"))

    # ── current_draw_amps: normal range ~8-15A, ~1% wildly out of range ───────
    .withColumn("current_draw_amps",
        F.when(F.col("_h4") < 1, F.round(F.lit(150.0) + (F.col("_h1").cast("double")), 2))  # fault: way too high
         .otherwise(F.round(F.lit(8.0) + (F.col("_h1").cast("double") / 100.0) * 7.0, 2)))

    # ── vibration_hz: normal range ~20-60Hz, ~2% null (dropped reading) ──────
    .withColumn("vibration_hz",
        F.when(F.col("_h2") < 2, F.lit(None).cast("double"))
         .otherwise(F.round(F.lit(20.0) + (F.col("_h2").cast("double") / 100.0) * 40.0, 2)))

    # ── temperature_c: normal ~40-75C, ~3% spike, ~2% negative glitch ────────
    .withColumn("temperature_c",
        F.when(F.col("_h3") < 2, F.round(F.lit(-5.0) - (F.col("_h3").cast("double")), 2))         # glitch: negative
         .when(F.col("_h3") < 5, F.round(F.lit(110.0) + (F.col("_h3").cast("double") * 2), 2))    # spike: overheating
         .otherwise(F.round(F.lit(40.0) + (F.col("_h3").cast("double") / 100.0) * 35.0, 2)))

    # ── error_code: 0 = OK, ~4% non-zero device-reported fault codes ─────────
    .withColumn("error_code",
        F.when(F.col("_h4") < 1, F.lit(101))   # overcurrent fault
         .when(F.col("_h4") < 2, F.lit(202))   # overheat fault
         .when(F.col("_h4") < 4, F.lit(303))   # vibration fault
         .otherwise(F.lit(0)))

    .select("sensor_id", "event_timestamp", "current_draw_amps",
            "vibration_hz", "temperature_c", "error_code")
)

print("sensor_stream schema:")
sensor_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Serialize to JSON and write to Kafka
# MAGIC
# MAGIC Kafka's structured streaming sink requires a `key` (optional) and `value`
# MAGIC column. We JSON-encode the full record as `value` and use `sensor_id` as
# MAGIC `key` — this means Kafka will route all readings from the same sensor to
# MAGIC the same partition (same key maps to same partition by default), which keeps
# MAGIC per-sensor ordering intact downstream, an important property for
# MAGIC correctly computing windowed aggregates per sensor later in Gold.

# COMMAND ----------

kafka_payload = (
    sensor_stream
    .withColumn("event_timestamp", F.col("event_timestamp").cast("string"))  # JSON-safe
    .select(
        F.col("sensor_id").cast(StringType()).alias("key"),
        F.to_json(F.struct(
            "sensor_id", "event_timestamp", "current_draw_amps",
            "vibration_hz", "temperature_c", "error_code"
        )).alias("value")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Start the streaming write to Kafka
# MAGIC
# MAGIC **Checkpointing:** required for every Structured Streaming write — it's how
# MAGIC Spark tracks which `rate`-source offsets have already been emitted, so a
# MAGIC job restart resumes from where it left off rather than reprocessing
# MAGIC (or skipping) data. The checkpoint lives in a Unity Catalog Volume so it
# MAGIC survives cluster restarts.
# MAGIC
# MAGIC **Trigger:** no `.trigger()` call below means Spark uses the default
# MAGIC micro-batch trigger — process a batch as soon as the previous one
# MAGIC finishes, continuously. This is correct for a job meant to run forever
# MAGIC (contrast with `trigger(availableNow=True)` used in the batch notebooks).

# COMMAND ----------

query = (
    kafka_payload.writeStream
    .format("kafka")
    .options(**kafka_options)
    .option("topic", KAFKA_TOPIC)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .outputMode("append")
    .start()
)

print(f"Streaming to Kafka topic '{KAFKA_TOPIC}' started.")
print(f"Checkpoint: {CHECKPOINT_PATH}")
print("This query runs indefinitely. View live metrics in the Databricks Job Run UI.")

# query.awaitTermination()  # uncomment when running as a scheduled continuous Job
                             # (leave commented while developing interactively so the
                             #  notebook cell returns control to you immediately)
