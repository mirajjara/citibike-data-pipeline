"""Submit a single existing Databricks job per Airflow run."""
import os
from datetime import datetime, timedelta, timezone

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import DAG
from airflow.timetables.trigger import CronTriggerTimetable

job_id = int(os.environ["DATABRICKS_JOB_ID"])
if job_id <= 0:
    raise ValueError("DATABRICKS_JOB_ID must be positive")

with DAG(
    dag_id="citibike_station_status_ingestion",
    schedule=CronTriggerTimetable(
        os.getenv("CITIBIKE_SCHEDULE", "*/15 * * * *"), timezone="UTC"
    ),
    start_date=datetime(2026, 12, 20, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["citibike", "databricks"],
) as dag:
    # Manual runs can lack a logical date. The run start survives task retries.
    ingest_station_status = DatabricksRunNowOperator(
        task_id="ingest_station_status",
        databricks_conn_id=os.getenv("DATABRICKS_CONN_ID", "databricks_default"),
        job_id=job_id,
        job_parameters={
            "scheduled_ts": "{{ (dag_run.logical_date or dag_run.start_date).isoformat() }}"
        },
        wait_for_termination=True,
        deferrable=False,
        polling_period_seconds=30,
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=12),
    )
