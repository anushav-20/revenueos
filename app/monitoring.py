from datetime import datetime, timezone

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import ConnectorState, PipelineRun


def freshness(db: Session, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now(timezone.utc)
    out = []
    for s in db.scalars(select(ConnectorState)):
        age = None
        if s.last_success_at:
            ls = s.last_success_at if s.last_success_at.tzinfo else s.last_success_at.replace(tzinfo=timezone.utc)
            age = (now - ls).total_seconds() / 60
        out.append({"source": s.source, "age_minutes": None if age is None else round(age, 1),
                    "stale": age is None or age > s.stale_after_minutes})
    return out


def alerts(db: Session, now: datetime | None = None) -> list[str]:
    msgs = [f"{f['source']} data is stale" for f in freshness(db, now) if f["stale"]]
    for src, in db.execute(select(PipelineRun.source).distinct()):
        last = db.scalar(select(PipelineRun).where(PipelineRun.source == src).order_by(PipelineRun.id.desc()))
        if last.status == "failed":
            msgs.append(f"{src} last run failed: {last.error}")
    return msgs


def pipeline_stats(db: Session) -> list[dict]:
    rows = db.execute(select(PipelineRun.source, PipelineRun.status, func.count(), func.avg(PipelineRun.duration_ms),
                             func.sum(PipelineRun.records)).group_by(PipelineRun.source, PipelineRun.status))
    return [{"source": s, "status": st, "runs": n, "avg_ms": int(ms or 0), "records": int(r or 0)} for s, st, n, ms, r in rows]
