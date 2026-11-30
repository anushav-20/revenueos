from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from sqlalchemy import select
from sqlalchemy.orm import Session
from starlette.responses import Response

from . import analytics, monitoring, quality
from .security import require_api_key, verify_webhook
from .db import get_db, init_db
from .merge import merge_record
from .connectors.base import Connector, Record
from .models import AuditLog, Company, Conflict, Contact, LineageEvent, PipelineRun, SyncHistory

WEBHOOKS = Counter("revenueos_webhook_events_total", "Webhook events", ["source"])


class WebhookConnector(Connector):
    def __init__(self, source: str, priority: int):
        self.source, self.priority = source, priority


@asynccontextmanager
async def lifespan(app):
    init_db()
    yield


app = FastAPI(title="RevenueOS", description="Unified revenue data infrastructure", lifespan=lifespan,
              dependencies=[Depends(require_api_key)])
PRIORITIES = {"hubspot": 5, "enrichment": 3, "outreach": 2, "product": 1}


@app.get("/health")
def health():
    return {"status": "ok"}


FRESHNESS = Gauge("revenueos_source_freshness_minutes", "Minutes since the last successful run", ["source"])


@app.get("/metrics")
def metrics(db: Session = Depends(get_db)):
    for f in monitoring.freshness(db):  # refreshed at scrape time
        if f["age_minutes"] is not None:
            FRESHNESS.labels(f["source"]).set(f["age_minutes"])
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/webhooks/{source}", dependencies=[Depends(verify_webhook)])
def webhook(source: str, events: list[dict], db: Session = Depends(get_db)):
    """Each event: {entity, id, data}. Merged immediately with the same conflict rules and lineage as batch ingestion."""
    conn, ok, bad = WebhookConnector(source, PRIORITIES.get(source, 1)), 0, 0
    run = PipelineRun(source=f"webhook:{source}", status="ok", records=0, errors=0, attempts=1)
    db.add(run)
    db.flush()
    for e in events:
        try:
            with db.begin_nested():
                merge_record(db, Record(e["entity"], str(e["id"]), e.get("data", {})), conn, run.id)
            ok += 1
        except Exception:
            bad += 1
    run.records, run.errors = ok, bad
    db.add(AuditLog(actor=source, action="webhook", detail={"ok": ok, "failed": bad, "run_id": run.id}))
    db.commit()
    quality.refresh_scores(db)
    WEBHOOKS.labels(source).inc(ok)
    return {"processed": ok, "failed": bad, "run_id": run.id}


@app.get("/companies")
def companies(db: Session = Depends(get_db)):
    return [{"id": c.id, "name": c.name, "domain": c.domain, "industry": c.industry, "employees": c.employees,
             "quality": c.quality_score, "summary": c.summary} for c in db.scalars(select(Company))]


@app.get("/contacts")
def contacts(db: Session = Depends(get_db)):
    return [{"id": c.id, "email": c.email, "name": c.name, "company_id": c.company_id, "email_valid": c.email_valid,
             "quality": c.quality_score} for c in db.scalars(select(Contact))]


@app.get("/quality/report")
def quality_report(db: Session = Depends(get_db)):
    return quality.report(db)


@app.get("/conflicts")
def conflicts(db: Session = Depends(get_db)):
    return [{"entity": c.entity, "entity_id": c.entity_id, "field": c.field, "kept": c.kept,
             "kept_source": c.kept_source, "rejected": c.rejected, "rejected_source": c.rejected_source}
            for c in db.scalars(select(Conflict).order_by(Conflict.id.desc()).limit(100))]


@app.get("/monitoring/freshness")
def freshness(db: Session = Depends(get_db)):
    return monitoring.freshness(db)


@app.get("/monitoring/alerts")
def alerts(db: Session = Depends(get_db)):
    return monitoring.alerts(db)


@app.get("/monitoring/pipelines")
def pipelines(db: Session = Depends(get_db)):
    return monitoring.pipeline_stats(db)


@app.get("/sync/history")
def sync_history(db: Session = Depends(get_db)):
    return [{"target": s.target, "entity": s.entity, "entity_id": s.entity_id, "status": s.status, "detail": s.detail}
            for s in db.scalars(select(SyncHistory).order_by(SyncHistory.id.desc()).limit(100))]


@app.get("/audit")
def audit(db: Session = Depends(get_db)):
    return [{"actor": a.actor, "action": a.action, "detail": a.detail, "at": a.created_at.isoformat()}
            for a in db.scalars(select(AuditLog).order_by(AuditLog.id.desc()).limit(100))]


@app.get("/analytics/revenue")
def revenue(db: Session = Depends(get_db)):
    return analytics.revenue_report(db)


def _lineage(e: LineageEvent) -> dict:
    return {"field": e.field, "action": e.action, "old": e.old_value, "new": e.new_value, "source": e.source,
            "external_id": e.external_id, "run_id": e.run_id, "at": e.created_at.isoformat()}


@app.get("/lineage/{entity}/{entity_id}")
def lineage(entity: str, entity_id: int, field: str | None = None, db: Session = Depends(get_db)):
    """Where every value of a company/contact came from: each set, override and rejected value, with source and run."""
    if entity not in ("company", "contact"):
        raise HTTPException(404, "entity must be company or contact")
    q = select(LineageEvent).where(LineageEvent.entity == entity, LineageEvent.entity_id == entity_id)
    if field:
        q = q.where(LineageEvent.field == field)
    events = [_lineage(e) for e in db.scalars(q.order_by(LineageEvent.id))]
    if not events:
        raise HTTPException(404, "no lineage recorded")
    obj = db.get(Company if entity == "company" else Contact, entity_id)
    return {"entity": entity, "entity_id": entity_id, "current": obj.field_meta, "events": events}


@app.get("/runs/{run_id}/lineage")
def run_lineage(run_id: int, db: Session = Depends(get_db)):
    """Everything one pipeline run changed."""
    run = db.get(PipelineRun, run_id)
    if not run:
        raise HTTPException(404, "run not found")
    events = list(db.scalars(select(LineageEvent).where(LineageEvent.run_id == run_id).order_by(LineageEvent.id)))
    by_action: dict[str, int] = {}
    for e in events:
        by_action[e.action] = by_action.get(e.action, 0) + 1
    return {"run": {"id": run.id, "source": run.source, "status": run.status, "records": run.records},
            "changes": by_action, "events": [{"entity": e.entity, "entity_id": e.entity_id, **_lineage(e)} for e in events]}
