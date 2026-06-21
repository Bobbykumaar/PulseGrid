# PulseGrid — Architecture Overview

## What This Project Is

PulseGrid is a hybrid streaming/batch IoT data platform that simulates an industrial
motor health monitor (mimicking an "IntelliAmp" sensor device), streams its telemetry
through Kafka into a Databricks Lakehouse, refines it through a Medallion architecture,
and serves curated insights into PostgreSQL for downstream applications — all
orchestrated externally by Apache Airflow.

It is the streaming counterpart to the earlier `retail-medallion-pipeline` (batch) and
`retail-apex` (Unity Catalog Volumes) projects. Where those projects taught batch ETL
at scale, PulseGrid teaches **continuous data engineering**: streaming ingestion,
exactly-once semantics, checkpointing, windowed aggregation, and external orchestration
of a system that never fully "finishes" running.

---

## End-to-End Data Flow

```
┌─────────────────────┐
│  01_sensor_simulator │   Databricks notebook, runs continuously
│  (PySpark rate source)│   spark.readStream.format("rate")
└──────────┬───────────┘
           │ writes JSON records
           ▼
┌─────────────────────┐
│   Kafka topic         │   sensors.intelliamp
│   (Confluent Cloud     │   SASL_SSL secured
│    or local Docker)    │
└──────────┬───────────┘
           │ spark.readStream.format("kafka")
           ▼
┌─────────────────────┐
│  02_bronze_ingestion  │   Structured Streaming, checkpointed
│  bronze_sensors        │   Raw JSON parsed, zero transformation
└──────────┬───────────┘
           │ triggered hourly by Airflow
           ▼
┌─────────────────────┐
│ 03_silver_transformation│ Dedup (sensor_id, timestamp)
│  silver_sensors          │ Anomaly flagging, not silent dropping
└──────────┬───────────┘
           │ triggered hourly by Airflow
           ▼
┌─────────────────────┐
│  04_gold_aggregates   │   5-min tumbling window averages
│  gold_motor_health     │   Z-ORDER BY (sensor_id, window_start)
└──────────┬───────────┘
           │ triggered hourly by Airflow
           ▼
┌─────────────────────┐
│  05_rdbms_export      │   JDBC upsert (MERGE)
│  PostgreSQL            │   motor_health_summary table
└─────────────────────┘
           │
           ▼
   BI tools / apps / dashboards
   read from PostgreSQL (fast, indexed, small)
```

---

## Why Two Different "Run Models" Exist Side-by-Side

This is the single most important architectural concept in PulseGrid, and the one
most learners get wrong at first.

### The generator and Bronze ingestion run continuously (24/7), natively in Databricks
- `01_sensor_simulator.py` and `02_bronze_ingestion.py` are **Structured Streaming**
  jobs. Once started, they run forever (or until you stop them), continuously
  processing new micro-batches as data arrives.
- These are scheduled as **Databricks Jobs with a "continuous" trigger** —
  Airflow does NOT start/stop these on a schedule. Airflow's job is to make sure
  they're *running*, not to repeatedly trigger them.

### Silver, Gold, and the PostgreSQL export run on an hourly batch schedule, triggered externally by Airflow
- `03_silver_transformation.py`, `04_gold_aggregates.py`, and `05_rdbms_export.py`
  are **batch** jobs (or `trigger(availableNow=True)` micro-batches that process
  everything new since last run, then stop).
- Airflow triggers these once an hour, in sequence, with retries and alerting —
  this is the classic "orchestrator calls a job, waits, calls the next job" pattern.

**Why split it this way?** Streaming the *raw* ingestion continuously keeps Bronze
always up to date with minimal latency (seconds). But re-running expensive
deduplication, windowed aggregation, and JDBC upserts on every micro-batch would be
wasteful and could overwhelm PostgreSQL with constant small writes. Batching
Silver→Gold→Postgres hourly is the standard "speed layer feeds a slower serving
layer" pattern used throughout the industry (a simplified Lambda architecture).

---

## Component Responsibilities

| Component | Technology | Run Model | Responsibility |
|---|---|---|---|
| Sensor Simulator | PySpark (`rate` source) | Continuous stream | Generate realistic + anomalous telemetry |
| Kafka | Confluent Cloud / Docker | Always-on broker | Durable, replayable message bus |
| Bronze Ingestion | PySpark Structured Streaming | Continuous stream | Raw capture, checkpointed, zero data loss |
| Silver Transformation | PySpark batch (`availableNow`) | Hourly (via Airflow) | Dedup, anomaly flagging, type safety |
| Gold Aggregation | PySpark batch | Hourly (via Airflow) | Windowed KPIs, Z-Order optimization |
| PostgreSQL Export | PySpark + JDBC | Hourly (via Airflow) | Serving layer for apps/BI |
| Airflow | Docker Compose, local | Always-on scheduler | External orchestration of the batch chain |

---

## Why PostgreSQL as a Serving Layer (and not just querying Delta directly)

Delta Lake / the Lakehouse is excellent for large-scale analytical workloads, but:
- Application backends and lightweight dashboards often expect a standard
  relational connection (psycopg2, ORMs, existing BI tool connectors) with
  millisecond point-lookup latency.
- Gold tables here are small (5-minute rolling aggregates per sensor) — a perfect
  size for a relational "hot" serving table that's cheap to query repeatedly.
- This mirrors a very common real-world pattern: **Lakehouse for scale and history,
  RDBMS for serving** the latest curated slice to operational systems.

---

## Security Note — Kafka SASL_SSL

Connecting Databricks to an external Kafka cluster (e.g. Confluent Cloud) requires
SASL_SSL authentication. Credentials should **never** be hardcoded in notebooks.
This project uses **Databricks Secrets** (`dbutils.secrets.get`) exclusively — see
`config/kafka_connection_setup.md` for the full setup walkthrough.
