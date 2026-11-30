"""Hourly incremental ingestion, quality refresh and a freshness gate.

Each source is a dynamically mapped task (retries with exponential backoff). The final gate fails the DAG run when
any source is stale or its last run failed, so Airflow's alerting/callbacks fire. Run Airflow with PYTHONPATH set to the
repository root so `app` is importable, and set REVENUEOS_SOURCES (comma separated, default: hubspot).
"""
import os
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

SOURCES = [s for s in os.getenv("REVENUEOS_SOURCES", "hubspot").split(",") if s]


@dag(
    dag_id="revenueos_ingest",
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2), "retry_exponential_backoff": True},
    tags=["revenueos"],
)
def revenueos_ingest():
    @task
    def ingest(source: str) -> dict:
        from app.jobs import ingest_source
        return ingest_source(source)

    @task
    def quality(results: list) -> dict:
        from app.jobs import refresh_quality
        return refresh_quality()

    @task
    def freshness(_report: dict) -> list:
        from app.jobs import freshness_gate
        return freshness_gate()

    freshness(quality(ingest.expand(source=SOURCES)))


revenueos_ingest()
