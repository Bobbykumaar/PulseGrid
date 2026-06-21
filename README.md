# PulseGrid — Real-Time IoT Streaming & Lakehouse Pipeline

A hybrid streaming/batch data engineering project that simulates an industrial
motor health monitor ("IntelliAmp"), streams telemetry through Kafka into a
Databricks Lakehouse, refines it through Bronze/Silver/Gold, and serves
curated insights into PostgreSQL — externally orchestrated by Apache Airflow.

This is the streaming counterpart to the earlier batch-oriented
**retail-medallion-pipeline** / **retail-apex** projects. Where those taught
large-scale batch ETL, PulseGrid teaches **continuous data engineering**:
streaming ingestion, checkpointing, windowed aggregation, exactly-once
semantics, and orchestrating a system that runs 24/7.

---

## Project Layout

```
pulsegrid/
│
├── notebooks/
│   ├── 01_sensor_simulator.py       # Continuous PySpark generator -> Kafka
│   ├── 02_bronze_ingestion.py       # Kafka -> Bronze Delta (streaming, checkpointed)
│   ├── 03_silver_transformation.py  # Dedup + anomaly flagging (hourly batch)
│   ├── 04_gold_aggregates.py        # 5-min windows + Z-Order (hourly batch)
│   └── 05_rdbms_export.py           # Gold -> PostgreSQL via JDBC upsert (hourly batch)
│
├── airflow/
│   └── dags/
│       └── databricks_iot_orchestration.py   # Hourly Silver->Gold->Export DAG
│
├── docker/
│   └── init-pulsegrid-db.sql        # Postgres schema (motor_health_summary, audit log)
│
├── config/
│   ├── kafka_connection_setup.md    # SASL_SSL setup (Confluent Cloud + local Docker option)
│   ├── databricks_connection_setup.md
│   ├── continuous_job_setup.md      # How to run notebooks 01 & 02 as continuous Jobs
│   └── postgres_setup.md            # Cloud Postgres vs local + ngrok tunnel
│
├── docs/
│   └── 01_architecture_overview.md  # Full data flow + run-model rationale
│
├── docker-compose.yml                # Local Airflow + Postgres
├── requirements.txt
└── README.md
```

---

## Architecture at a Glance

```
Generator (rate source) -> Kafka (sensors.intelliamp) -> Bronze (streaming)
    -> Silver (hourly batch, dedup + anomaly flags)
    -> Gold (hourly batch, 5-min windows + Z-Order)
    -> PostgreSQL (hourly batch, JDBC upsert)
```

See `docs/01_architecture_overview.md` for the full diagram and — most
importantly — **why two different run models coexist**: the generator and
Bronze ingestion run continuously inside Databricks (not orchestrated by
Airflow at all), while Silver, Gold, and the Postgres export are triggered
hourly by Airflow. Understanding that split is the core architectural lesson
of this project.

---

## Quick Start

### 1. Local orchestration stack
```bash
docker compose up -d
# Airflow UI: http://localhost:8080  (admin / admin)
```

### 2. Kafka
Follow `config/kafka_connection_setup.md` — Confluent Cloud (recommended) or
local Docker Kafka.

### 3. Databricks secrets
```bash
databricks secrets create-scope --scope pulsegrid
databricks secrets put --scope pulsegrid --key kafka-bootstrap-servers
databricks secrets put --scope pulsegrid --key kafka-api-key
databricks secrets put --scope pulsegrid --key kafka-api-secret
databricks secrets put --scope pulsegrid --key postgres-host
databricks secrets put --scope pulsegrid --key postgres-port
databricks secrets put --scope pulsegrid --key postgres-database
databricks secrets put --scope pulsegrid --key postgres-user
databricks secrets put --scope pulsegrid --key postgres-password
```

### 4. Postgres schema
```bash
psql -h <host> -U <user> -d pulsegrid -f docker/init-pulsegrid-db.sql
```
(Already applied automatically if using the local Docker stack.)

### 5. Start the continuous jobs in Databricks
Create two Databricks Jobs with **Continuous** trigger type wrapping
`01_sensor_simulator.py` and `02_bronze_ingestion.py`. See
`config/continuous_job_setup.md`.

### 6. Create the batch jobs + wire up Airflow
Create three more Databricks Jobs (Silver, Gold, Export) and connect Airflow
to Databricks. See `config/databricks_connection_setup.md`. Update the Job
IDs in `airflow/dags/databricks_iot_orchestration.py`.

### 7. Trigger and watch
```bash
docker exec -it pulsegrid_airflow_webserver airflow dags trigger pulsegrid_iot_orchestration
```
Watch progress in the Airflow UI Graph view, then query results:
```sql
SELECT * FROM motor_health_summary WHERE is_failure_risk = TRUE ORDER BY window_start DESC;
```

---

## Key Engineering Concepts Demonstrated

| Concept | Where |
|---|---|
| Synthetic streaming generation via `rate` source | `01_sensor_simulator.py` |
| SASL_SSL Kafka authentication via Databricks Secrets | `config/kafka_connection_setup.md` |
| Structured Streaming with checkpointing | `01`, `02` |
| `trigger(availableNow=True)` — Auto Loader-style batch-like ingestion | `02_bronze_ingestion.py` |
| Window-function deduplication on natural keys | `03_silver_transformation.py` |
| Flag-don't-drop data quality philosophy | `03_silver_transformation.py` |
| Idempotent Delta `MERGE` for safe retries | `03`, `04` |
| Tumbling window aggregation (`F.window()`) | `04_gold_aggregates.py` |
| Simple, explainable failure-risk heuristics | `04_gold_aggregates.py` |
| `OPTIMIZE ... ZORDER BY` on multi-dimensional query patterns | `04_gold_aggregates.py` |
| JDBC staging table + native `INSERT ... ON CONFLICT` upsert | `05_rdbms_export.py` |
| Operational audit logging | `02`, `05` |
| External orchestration with `DatabricksRunNowOperator` | `databricks_iot_orchestration.py` |
| Retry/backoff strategy backed by idempotent downstream jobs | `databricks_iot_orchestration.py` |
| Continuous vs. scheduled run-model separation | Whole project — see `docs/01_architecture_overview.md` |

---

## What's Intentionally Left as an Extension

To keep the core pipeline focused and learnable, a few things are documented
but not fully implemented — good "next steps" once you're comfortable with
the base project:

- **Continuous job health-check sensor in Airflow** — sketch provided in
  `databricks_iot_orchestration.py` comments
- **Real alerting** (Slack/PagerDuty) in place of the `notify_success` print
- **ML-based anomaly detection** to replace the threshold-based failure-risk
  heuristic in Gold — the column structure is already shaped for this
- **dbt** for the Silver/Gold SQL logic, as an alternative to inline PySpark

---

## License

MIT — free to use, adapt, and build on.
