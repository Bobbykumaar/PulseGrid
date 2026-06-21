# Setting Up Continuous Databricks Jobs (Streaming Notebooks)

`01_sensor_simulator.py` and `02_bronze_ingestion.py` are Structured Streaming
jobs designed to run **continuously** — they never naturally terminate. This is
fundamentally different from the batch notebooks (Silver/Gold/Export), which
Airflow triggers on a schedule and which complete and exit.

## Why these are NOT triggered by Airflow

If Airflow tried to "run" a continuous streaming job hourly the way it runs
the batch jobs, each trigger would either:
- Time out waiting for a job that never finishes, or
- Spawn a duplicate streaming query writing to the same checkpoint, causing
  conflicts

Instead, continuous jobs are started **once** and left running, supervised by
Databricks' own job retry/restart mechanism — not by Airflow.

## Setup Steps

1. In Databricks: **Workflows** then **Jobs** then **Create Job**
2. Name: `pulsegrid-sensor-simulator`
3. Task → Notebook: `01_sensor_simulator.py`
4. Cluster: a small dedicated cluster (this only needs to run the `rate` source
   and a lightweight Kafka producer — a single-node cluster is sufficient)
5. **Trigger type**: **Continuous** (not "Scheduled") — found under the
   Job's trigger settings. This tells Databricks to automatically restart the
   job if it fails, and to treat it as an always-on service rather than a
   one-shot run.
6. Repeat for `pulsegrid-bronze-ingestion` wrapping `02_bronze_ingestion.py`

## Monitoring

Both jobs expose a live streaming metrics UI in the Databricks **Job Run**
page — input rate, processing rate, batch duration. Watch for:
- **Input rate > processing rate sustained over time** → the job is falling
  behind; consider increasing cluster size or `maxOffsetsPerTrigger`
- **Batch duration approaching trigger interval** → same signal, less severe

## Stopping for development

When iterating on code, stop the continuous job from the Databricks UI
(**Job Runs** then **Stop**) before editing the notebook, then restart. Editing a
notebook attached to a *running* continuous stream will not take effect until
the stream is restarted.

## Relationship to Airflow

Airflow's DAG (`databricks_iot_orchestration.py`) assumes these two continuous
jobs are already running and healthy — it focuses exclusively on the
Silver to Gold to Postgres batch chain. A production setup would add a separate
lightweight Airflow sensor task that checks "is the continuous job still
RUNNING?" via the Databricks API and alerts if not — left as a documented
extension in the DAG's docstring rather than implemented here, to keep the
core orchestration logic clear for learning purposes.
