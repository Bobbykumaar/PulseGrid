"""
databricks_iot_orchestration.py

Airflow DAG for the PulseGrid project — orchestrates the BATCH portion of the
pipeline (Silver -> Gold -> PostgreSQL Export) on an hourly schedule.

===============================================================================
IMPORTANT -- read before assuming this DAG controls the whole pipeline:

This DAG does NOT start, stop, or manage:
    - 01_sensor_simulator.py   (runs as a CONTINUOUS Databricks Job)
    - 02_bronze_ingestion.py   (runs as a CONTINUOUS Databricks Job)

Those two notebooks are set up once as "Continuous" trigger-type Databricks
Jobs (see config/continuous_job_setup.md) and run 24/7 independently,
supervised by Databricks' own job-restart mechanism.

This DAG is responsible ONLY for the downstream BATCH chain:
    Silver Transformation -> Gold Aggregation -> PostgreSQL Export

Why split responsibility this way? Streaming ingestion (Bronze) should never
pause waiting for an external scheduler tick -- it needs to keep consuming
from Kafka continuously to avoid falling behind / hitting topic retention
limits. The expensive batch work (dedup, windowed aggregation, JDBC upserts)
is naturally suited to a periodic schedule instead. See
docs/01_architecture_overview.md for the full architectural rationale.
===============================================================================

Setup required before this DAG will run successfully:
    1. Create 3 Databricks Jobs (one per notebook) -- see
       config/databricks_connection_setup.md
    2. Note each Job ID and paste them into the constants below
    3. Add an Airflow Connection named 'databricks_default' pointing at your
       workspace with a Personal Access Token
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule


# ═══════════════════════════════════════════════════════════════════════════
# CONFIGURATION — replace these with your actual Databricks Job IDs
# (created per config/databricks_connection_setup.md)
# ═══════════════════════════════════════════════════════════════════════════

DATABRICKS_CONN_ID = "databricks_default"

SILVER_JOB_ID = "101"   # wraps 03_silver_transformation.py
GOLD_JOB_ID   = "102"   # wraps 04_gold_aggregates.py
EXPORT_JOB_ID = "103"   # wraps 05_rdbms_export.py


# ═══════════════════════════════════════════════════════════════════════════
# DAG-LEVEL DEFAULT ARGS — retry / alerting behavior applied to every task
# ═══════════════════════════════════════════════════════════════════════════

default_args = {
    "owner": "pulsegrid",
    "depends_on_past": False,        # each hourly run is independent of the previous one's success
    "email_on_failure": False,       # set True + configure SMTP in airflow.cfg for real alerting
    "email_on_retry": False,
    "retries": 2,                    # transient Databricks/network issues get 2 retries
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,   # 3min, then ~6min between retries -- avoids hammering
                                          # a struggling cluster/service immediately after failure
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),  # safety net: kill a hung task rather than
                                                   # blocking the next scheduled run indefinitely
}


# ═══════════════════════════════════════════════════════════════════════════
# DAG DEFINITION
# ═══════════════════════════════════════════════════════════════════════════

with DAG(
    dag_id="pulsegrid_iot_orchestration",
    description="Hourly Silver -> Gold -> PostgreSQL export chain for the PulseGrid IoT pipeline",
    default_args=default_args,

    # Hourly schedule -- aligned with the architectural decision that Bronze
    # streams continuously but downstream batch processing runs periodically.
    schedule_interval="@hourly",

    start_date=datetime(2026, 1, 1),
    catchup=False,            # don't backfill historical hourly runs on first deploy
    max_active_runs=1,        # never let two hourly runs overlap -- Silver/Gold use MERGE
                               # keyed on natural keys, so overlapping runs are *safe*, but
                               # serializing them avoids wasted concurrent cluster spend
    tags=["pulsegrid", "iot", "databricks", "medallion"],
) as dag:

    # ─────────────────────────────────────────────────────────────────────
    # TASK 1: Silver Transformation
    # ─────────────────────────────────────────────────────────────────────
    run_silver = DatabricksRunNowOperator(
        task_id="run_silver_transformation",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=SILVER_JOB_ID,
        # DatabricksRunNowOperator triggers an EXISTING job (vs.
        # DatabricksSubmitRunOperator, which defines a job inline on every
        # call). RunNow is preferred here because the job's cluster config,
        # notebook path, and permissions are managed centrally in Databricks
        # Workflows UI -- Airflow's only responsibility is "run it now".
    )

    # ─────────────────────────────────────────────────────────────────────
    # TASK 2: Gold Aggregation
    # ─────────────────────────────────────────────────────────────────────
    run_gold = DatabricksRunNowOperator(
        task_id="run_gold_aggregates",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=GOLD_JOB_ID,
    )

    # ─────────────────────────────────────────────────────────────────────
    # TASK 3: PostgreSQL Export
    # ─────────────────────────────────────────────────────────────────────
    run_export = DatabricksRunNowOperator(
        task_id="run_rdbms_export",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=EXPORT_JOB_ID,
    )

    # ─────────────────────────────────────────────────────────────────────
    # TASK 4: Pipeline completion notification (placeholder)
    # ─────────────────────────────────────────────────────────────────────
    def log_pipeline_completion(**context):
        """
        Lightweight completion hook. In a production setup, replace this
        with a Slack/PagerDuty/email notification call. Kept as a plain
        PythonOperator here so the DAG has zero external dependencies
        beyond the Databricks provider -- easy to run on a fresh Airflow
        install for learning purposes.
        """
        run_id = context["run_id"]
        print(f"PulseGrid hourly batch chain completed successfully. Run: {run_id}")
        print("Silver -> Gold -> PostgreSQL export all succeeded.")

    notify_success = PythonOperator(
        task_id="notify_pipeline_success",
        python_callable=log_pipeline_completion,
        trigger_rule=TriggerRule.ALL_SUCCESS,   # only fires if every upstream task succeeded
    )

    # ─────────────────────────────────────────────────────────────────────
    # TASK DEPENDENCIES — strict sequential chain
    # ─────────────────────────────────────────────────────────────────────
    # Silver must complete before Gold reads from it; Gold must complete
    # before Export reads from it. This is a linear DAG by necessity --
    # there's no parallelism to exploit since each stage consumes the
    # previous stage's output table.
    run_silver >> run_gold >> run_export >> notify_success


# ═══════════════════════════════════════════════════════════════════════════
# OPERATIONAL NOTES (for learning / future extension)
# ═══════════════════════════════════════════════════════════════════════════
#
# 1. DatabricksRunNowOperator vs DatabricksSubmitRunOperator
#    - RunNowOperator: triggers a job that ALREADY EXISTS in Databricks
#      Workflows. Cluster config, libraries, and notebook path are defined
#      once in the Databricks UI and reused every run. Preferred when the
#      job definition is stable and you want Databricks to own that config.
#    - SubmitRunOperator: defines the entire job spec (cluster, notebook,
#      libraries) INLINE in the DAG file itself, creating an ephemeral
#      one-off run with no permanent Job object in Databricks. Useful for
#      dynamic/parameterized jobs, but means cluster config lives in your
#      Airflow code rather than Databricks Workflows -- a tradeoff in
#      "where does this config live" more than a correctness difference.
#    This project uses RunNowOperator because the three batch jobs have
#    fixed, simple configs well-suited to being managed in the Databricks UI.
#
# 2. Extending this DAG with a "continuous job health check" sensor:
#    A production version of this DAG might add a task BEFORE run_silver
#    that calls the Databricks Jobs API to confirm the continuous Bronze
#    ingestion job is in a RUNNING state, and alerts (without failing the
#    whole DAG) if it's stopped. Sketch:
#
#        from airflow.providers.databricks.hooks.databricks import DatabricksHook
#        def check_continuous_job_health(job_id, **context):
#            hook = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID)
#            runs = hook.get_run_state(job_id)  # inspect via Jobs API
#            if runs.life_cycle_state != "RUNNING":
#                # send alert -- but don't raise, since Silver/Gold/Export
#                # can still safely process whatever Bronze data already exists
#                pass
#
#    Left undeveloped here to keep the core orchestration logic focused and
#    readable for learning purposes.
#
# 3. Idempotency note: every downstream notebook (Silver, Gold, Export) uses
#    MERGE / INSERT ... ON CONFLICT keyed on natural keys (sensor_id +
#    timestamp/window_start). This means Airflow's `retries` setting is safe
#    to use -- a retried task re-processes the same data and upserts to the
#    same rows, rather than creating duplicates. This idempotency is WHY the
#    retry_delay / retry_exponential_backoff settings above are meaningful:
#    retrying is a safe, correct response to a transient failure here.
