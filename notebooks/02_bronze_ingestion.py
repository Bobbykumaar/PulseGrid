# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Bronze Ingestion: Kafka to Delta
# MAGIC
# MAGIC **Purpose:** Continuously consume from the `sensors.intelliamp` Kafka topic,
# MAGIC parse the JSON payload, and append raw records to the Bronze Delta table
# MAGIC `workspace.default.bronze_sensors` — with checkpointing for exactly-once
# MAGIC processing guarantees.
# MAGIC
# MAGIC **This notebook is designed to run as a CONTINUOUS Databricks Job** — see
# MAGIC `config/continuous_job_setup.md`. It is NOT triggered by Airflow.
# MAGIC
# MAGIC ### Bronze principle: capture raw, transform nothing
# MAGIC Bronze stores the data exactly as it arrived (plus minimal metadata) —
# MAGIC including the bad readings (negative temperatures, null vibration, etc).
# MAGIC This means if a cleaning rule in Silver turns out to be wrong, you can
# MAGIC always re-derive a corrected Silver table from Bronze without re-ingesting
# MAGIC from Kafka (which may have already expired the relevant offsets).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration

# COMMAND ----------

KAFKA_TOPIC      = "sensors.intelliamp"
BRONZE_TABLE     = "workspace.default.bronze_sensors"
CHECKPOINT_PATH  = "/Volumes/workspace/default/pulsegrid/checkpoints/bronze_sensors"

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
    "subscribe": KAFKA_TOPIC,
    # startingOffsets="earliest" only matters on the VERY FIRST run (before a
    # checkpoint exists). After that, the checkpoint always wins and dictates
    # where to resume -- this option is effectively ignored on subsequent runs.
    "startingOffsets": "earliest",
    # failOnDataLoss=false is appropriate for a learning/dev topic where you might
    # manually delete/recreate the topic. In production, leave this at the
    # default `true` so silent data loss from topic retention isn't masked.
    "failOnDataLoss": "false",
}

# ── Expected JSON schema from the producer (01_sensor_simulator.py) ─────────
sensor_schema = StructType([
    StructField("sensor_id",          StringType(),    True),
    StructField("event_timestamp",    StringType(),    True),   # parsed to timestamp below
    StructField("current_draw_amps",  DoubleType(),    True),
    StructField("vibration_hz",       DoubleType(),    True),
    StructField("temperature_c",      DoubleType(),    True),
    StructField("error_code",         IntegerType(),   True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read from Kafka as a stream

# COMMAND ----------

kafka_stream = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
)

# Kafka's raw schema: key, value, topic, partition, offset, timestamp, timestampType
# `value` is bytes -- we cast to string then parse JSON in the next step.
print("Raw Kafka stream schema:")
kafka_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Parse JSON payload + retain Kafka metadata
# MAGIC
# MAGIC We keep `kafka_partition`, `kafka_offset`, and `kafka_timestamp` alongside
# MAGIC the parsed payload. These are invaluable for debugging ("which Kafka
# MAGIC message produced this row?") and are cheap to store.
# MAGIC
# MAGIC **Malformed JSON handling:** `from_json` with a defined schema returns
# MAGIC `NULL` for fields it can't parse rather than throwing — so a corrupted
# MAGIC message doesn't crash the stream, it just produces a row with null payload
# MAGIC fields, which Silver can detect and flag.

# COMMAND ----------

parsed_stream = (
    kafka_stream
    .select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), sensor_schema).alias("payload"),
    )
    .select(
        "payload.sensor_id",
        F.to_timestamp("payload.event_timestamp").alias("event_timestamp"),
        "payload.current_draw_amps",
        "payload.vibration_hz",
        "payload.temperature_c",
        "payload.error_code",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )
    .withColumn("_ingest_timestamp", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write to Bronze Delta table — `trigger(availableNow=True)`
# MAGIC
# MAGIC **Trigger choice rationale:** Unlike `01_sensor_simulator.py` (which uses
# MAGIC the default continuous trigger because it must always be producing data),
# MAGIC this notebook uses `trigger(availableNow=True)`:
# MAGIC - Processes everything currently available in Kafka, then **stops**
# MAGIC - When run as a **continuous Databricks Job**, Databricks immediately
# MAGIC   restarts it on completion — net effect is near-continuous ingestion,
# MAGIC   but with clean batch boundaries (easier to reason about and monitor
# MAGIC   than an open-ended micro-batch stream)
# MAGIC - This is the Databricks-recommended pattern for "streaming-like batch"
# MAGIC   workloads and plays well with Bronze's append-only, checkpointed model
# MAGIC
# MAGIC **`mergeSchema`:** allows the Bronze table to absorb new columns if the
# MAGIC producer schema evolves later, without manual ALTER TABLE statements.

# COMMAND ----------

query = (
    parsed_stream.writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(BRONZE_TABLE)
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Verify

# COMMAND ----------

row_count = spark.table(BRONZE_TABLE).count()
print(f"bronze_sensors row count: {row_count:,}")

display(spark.table(BRONZE_TABLE).orderBy(F.desc("_ingest_timestamp")).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Quick data quality preview (informational only — Silver does the real work)

# COMMAND ----------

dq_preview = spark.sql(f"""
    SELECT
        COUNT(*)                                                    AS total_rows,
        SUM(CASE WHEN vibration_hz IS NULL THEN 1 ELSE 0 END)        AS null_vibration,
        SUM(CASE WHEN temperature_c < 0 THEN 1 ELSE 0 END)           AS negative_temp,
        SUM(CASE WHEN temperature_c > 100 THEN 1 ELSE 0 END)         AS overheat_spike,
        SUM(CASE WHEN current_draw_amps > 100 THEN 1 ELSE 0 END)     AS current_fault,
        SUM(CASE WHEN error_code != 0 THEN 1 ELSE 0 END)             AS device_errors
    FROM {BRONZE_TABLE}
""")
display(dq_preview)

print()
print("Next: run 03_silver_transformation.py (triggered hourly by Airflow)")
