"""Pipeline jobs as plain functions. Celery tasks, the Airflow DAG and tests all call these."""
from .connectors.hubspot import HubSpotConnector
from .db import SessionLocal
from .monitoring import alerts
from .pipeline import run_connector
from .quality import refresh_scores


class StaleDataError(RuntimeError):
    """Raised by the freshness gate so a scheduler (Airflow) marks the run failed and alerts."""


def build_connector(source: str):
    if source == "hubspot":
        return HubSpotConnector()
    raise KeyError(f"no connector registered for {source!r} (see app/connectors/generic.py)")


def ingest_source(source: str, connector=None, session_factory=SessionLocal) -> dict:
    with session_factory() as db:
        run = run_connector(db, connector or build_connector(source))
        out = {"source": source, "run_id": run.id, "status": run.status, "records": run.records, "errors": run.errors}
    if run.status != "ok":
        raise RuntimeError(f"{source} ingestion failed: {run.error}")  # lets the scheduler retry
    return out


def refresh_quality(session_factory=SessionLocal) -> dict:
    with session_factory() as db:
        refresh_scores(db)
        from .quality import report
        return report(db)


def freshness_gate(session_factory=SessionLocal) -> list[str]:
    with session_factory() as db:
        problems = alerts(db)
    if problems:
        raise StaleDataError("; ".join(problems))
    return problems
