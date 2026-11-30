"""Scheduled / incremental ingestion with rate-limit handling, retries, metrics and audit trail."""
import time
from datetime import datetime, timezone

from sqlalchemy.orm import Session

from .connectors.base import Connector, RateLimited
from .merge import merge_record
from .models import AuditLog, ConnectorState, PipelineRun
from .quality import refresh_scores


def run_connector(db: Session, conn: Connector, max_attempts: int = 4, sleep=time.sleep, max_pages: int = 1000) -> PipelineRun:
    state = db.get(ConnectorState, conn.source) or ConnectorState(source=conn.source)
    db.add(state)
    since = state.cursor
    start = time.perf_counter()
    run = PipelineRun(source=conn.source, status="ok", records=0, errors=0, attempts=1)
    page_cursor, high, attempts, failures, throttles = None, since, 0, 0, 0
    try:
        for _ in range(max_pages):
            while True:  # retry only the current page, so a flaky API doesn't redo finished work
                attempts += 1
                try:
                    page = conn.fetch(page_cursor, since)
                    break
                except RateLimited as e:  # back off as told; bounded so we never spin forever
                    throttles += 1
                    if throttles > 50:
                        raise
                    sleep(min(e.retry_after, 60))
                except Exception:
                    failures += 1
                    if failures >= max_attempts:
                        raise
                    sleep(min(2 ** failures, 30) if sleep is time.sleep else 0)
            for rec in page.records:
                try:
                    with db.begin_nested():
                        merge_record(db, rec, conn)
                    run.records += 1
                except Exception:
                    run.errors += 1
            if page.high_water and (high is None or page.high_water > high):
                high = page.high_water
            if not page.next_cursor:
                break
            page_cursor = page.next_cursor
        state.cursor, state.last_success_at = high, datetime.now(timezone.utc)
    except Exception as e:
        run.status, run.error = "failed", f"{type(e).__name__}: {e}"
    run.attempts = attempts
    run.duration_ms = int((time.perf_counter() - start) * 1000)
    db.add(run)
    db.add(AuditLog(actor="pipeline", action="ingest", detail={"source": conn.source, "status": run.status,
                                                                 "records": run.records, "errors": run.errors}))
    db.commit()
    if run.status == "ok":
        refresh_scores(db)
    return run
