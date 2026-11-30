"""Entity resolution + field-level conflict resolution across sources.
Rule: higher source priority wins; equal priority -> most recent wins; every override of a
different, non-null value is recorded in `conflicts`."""
from datetime import datetime, timezone

import pandas as pd
from rapidfuzz import fuzz
from sqlalchemy import select
from sqlalchemy.orm import Session

from .ai import categorize_activity, classify_industry, summarize_company
from .connectors.base import Connector, Record
from .models import Activity, AuditLog, Company, Conflict, Contact, ExternalRef, LineageEvent, Opportunity
from .normalize import normalize_domain, normalize_email, normalize_name, to_int

def _norm_company(d: dict) -> dict:
    return {"name": (d.get("name") or "").strip() or None, "domain": normalize_domain(d.get("domain") or d.get("website")),
            "industry": d.get("industry") or None, "employees": to_int(d.get("employees")), "country": d.get("country") or None}


def _norm_contact(d: dict) -> dict:
    return {"email": normalize_email(d.get("email")), "name": d.get("name") or None, "title": d.get("title") or None}


def _trace(db: Session, entity: str, obj, field: str, action: str, old, new, source: str, trace: dict | None):
    db.add(LineageEvent(entity=entity, entity_id=obj.id, field=field, action=action,
                        old_value=None if old is None else str(old), new_value=None if new is None else str(new),
                        source=source, external_id=(trace or {}).get("external_id"), run_id=(trace or {}).get("run_id")))


def _apply(db: Session, obj, entity: str, new: dict, source: str, prio: int, at: datetime, prios: dict[str, int],
           trace: dict | None = None):
    meta = dict(obj.field_meta or {})
    for f, v in new.items():
        if v is None:
            continue
        cur = getattr(obj, f)
        m = meta.get(f)
        if cur is None:
            setattr(obj, f, v); meta[f] = {"source": source, "at": at.isoformat(), "prio": prio}
            _trace(db, entity, obj, f, "set", None, v, source, trace)
            continue
        if cur == v:
            continue
        cur_prio = (m or {}).get("prio", 0)
        cur_at = (m or {}).get("at", "")
        wins = prio > cur_prio or (prio == cur_prio and at.isoformat() > cur_at)
        kept, rej = (v, cur) if wins else (cur, v)
        ks, rs = (source, (m or {}).get("source", "unknown")) if wins else ((m or {}).get("source", "unknown"), source)
        db.add(Conflict(entity=entity, entity_id=obj.id, field=f, kept=str(kept), kept_source=ks,
                        rejected=str(rej), rejected_source=rs))
        if wins:
            setattr(obj, f, v); meta[f] = {"source": source, "at": at.isoformat(), "prio": prio}
        _trace(db, entity, obj, f, "override" if wins else "rejected", cur, v, source, trace)
    obj.field_meta = meta


def _ref(db, source, entity, ext_id):
    return db.scalar(select(ExternalRef).where(ExternalRef.source == source, ExternalRef.entity == entity,
                                               ExternalRef.external_id == ext_id))


def _find_company(db: Session, n: dict) -> Company | None:
    if n["domain"]:
        hit = db.scalar(select(Company).where(Company.domain == n["domain"]))
        if hit:
            return hit
    if not n["name"]:
        return None
    nn = normalize_name(n["name"])
    for c in db.scalars(select(Company)):
        if n["domain"] and c.domain and c.domain != n["domain"]:
            continue
        if c.normalized_name == nn or fuzz.ratio(c.normalized_name, nn) >= 92:
            return c
    return None


def merge_record(db: Session, rec: Record, conn: Connector, run_id: int | None = None):
    trace = {"run_id": run_id, "external_id": rec.external_id}
    at = rec.updated_at or datetime.now(timezone.utc)
    ref = _ref(db, conn.source, rec.entity, rec.external_id)
    if rec.entity == "company":
        n = _norm_company(rec.data)
        if not n["name"]:
            raise ValueError("company without name")
        obj = db.get(Company, ref.entity_id) if ref else _find_company(db, n)
        if obj is None:
            obj = Company(name=n["name"], normalized_name=normalize_name(n["name"]), field_meta={})
            db.add(obj); db.flush()
            _apply(db, obj, "company", {k: n[k] for k in ("name", "domain", "industry", "employees", "country")}, conn.source, conn.priority, at, {}, trace=trace)
        else:
            _apply(db, obj, "company", n, conn.source, conn.priority, at, {}, trace=trace)
            obj.normalized_name = normalize_name(obj.name)
        if not obj.industry:  # AI enrichment of gaps
            obj.industry = classify_industry(f"{obj.name} {rec.data.get('description', '')}")
        if not obj.summary:
            obj.summary = summarize_company(obj.name, obj.industry, obj.employees)
    elif rec.entity == "contact":
        n = _norm_contact(rec.data)
        obj = db.get(Contact, ref.entity_id) if ref else (db.scalar(select(Contact).where(Contact.email == n["email"])) if n["email"] else None)
        if obj is None:
            obj = Contact(field_meta={}); db.add(obj); db.flush()
        _apply(db, obj, "contact", n, conn.source, conn.priority, at, {}, trace=trace)
        cdom = rec.data.get("company_domain") or (n["email"].split("@")[1] if n["email"] else None)
        if cdom and not obj.company_id:
            co = db.scalar(select(Company).where(Company.domain == normalize_domain(cdom)))
            obj.company_id = co.id if co else None
    elif rec.entity == "opportunity":
        co = db.scalar(select(Company).where(Company.domain == normalize_domain(rec.data.get("company_domain")))) if rec.data.get("company_domain") else None
        obj = db.get(Opportunity, ref.entity_id) if ref else Opportunity(source=conn.source, stage="lead", amount=0)
        obj.company_id = co.id if co else obj.company_id
        obj.stage, obj.amount = rec.data.get("stage", obj.stage), float(rec.data.get("amount") or 0)
        if rec.data.get("created_at"):
            obj.created_at = pd.to_datetime(rec.data["created_at"], utc=True).to_pydatetime()
        if rec.data.get("closed_at"):
            obj.closed_at = pd.to_datetime(rec.data["closed_at"], utc=True).to_pydatetime()
        db.add(obj); db.flush()
    elif rec.entity == "activity":
        if ref:
            return
        co = db.scalar(select(Company).where(Company.domain == normalize_domain(rec.data.get("company_domain")))) if rec.data.get("company_domain") else None
        obj = Activity(company_id=co.id if co else None, source=conn.source, raw_kind=rec.data.get("kind", ""),
                       category=categorize_activity(rec.data.get("kind", "")), occurred_at=at)
        db.add(obj); db.flush()
    else:
        raise ValueError(f"unknown entity {rec.entity}")
    if not ref:
        db.add(ExternalRef(source=conn.source, entity=rec.entity, external_id=rec.external_id, entity_id=obj.id))
    db.flush()
