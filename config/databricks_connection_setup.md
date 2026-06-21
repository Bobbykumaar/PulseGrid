# Connecting Airflow to Databricks — Setup Guide

This project's Airflow DAG (`databricks_iot_orchestration.py`) triggers Databricks
Jobs using the `apache-airflow-providers-databricks` package, which is already
installed via `_PIP_ADDITIONAL_REQUIREMENTS` in `docker-compose.yml`.

---

## 1. Create a Databricks Personal Access Token

1. In Databricks: **User Settings** then **Developer** then **Access tokens** then **Generate new token**
2. Set a reasonable expiry (e.g. 90 days) and copy the token immediately

## 2. Create the three Databricks Jobs that Airflow will trigger

Airflow does not submit notebook code directly — it triggers pre-registered
**Databricks Jobs**, each wrapping one notebook. Create these in
**Workflows** then **Jobs** then **Create Job**:

| Job Name | Notebook | Job ID (note this down) |
|---|---|---|
| `pulsegrid-silver-transform` | `03_silver_transformation.py` | e.g. `101` |
| `pulsegrid-gold-aggregates`  | `04_gold_aggregates.py`        | e.g. `102` |
| `pulsegrid-rdbms-export`     | `05_rdbms_export.py`           | e.g. `103` |

(`01_sensor_simulator.py` and `02_bronze_ingestion.py` are set up as
**continuous** Databricks Jobs separately — see
`config/continuous_job_setup.md` — and are NOT triggered by Airflow.)

Note each Job ID; the DAG references them by ID.

## 3. Add the Databricks connection in Airflow

### Via the Airflow UI
1. Open `http://localhost:8080` then **Admin** then **Connections** then **+**
2. Fill in:
   - **Connection Id**: `databricks_default`
   - **Connection Type**: `Databricks`
   - **Host**: `https://<your-workspace>.cloud.databricks.com`
   - **Password**: paste your Personal Access Token here
3. Save

### Or via the Airflow CLI (inside the container)
```bash
docker exec -it pulsegrid_airflow_webserver airflow connections add 'databricks_default' \
    --conn-type 'databricks' \
    --conn-host 'https://<your-workspace>.cloud.databricks.com' \
    --conn-password '<your-personal-access-token>'
```

## 4. Update the DAG with your actual Job IDs

In `airflow/dags/databricks_iot_orchestration.py`, update:
```python
SILVER_JOB_ID = "101"   # replace with your real Job ID
GOLD_JOB_ID   = "102"
EXPORT_JOB_ID = "103"
```

## 5. Verify

```bash
docker exec -it pulsegrid_airflow_webserver airflow dags list
docker exec -it pulsegrid_airflow_webserver airflow dags trigger pulsegrid_iot_orchestration
```

Then check the Airflow UI Graph view to confirm tasks run in sequence and
the Databricks UI **Job Runs** tab to confirm each job actually executed.
