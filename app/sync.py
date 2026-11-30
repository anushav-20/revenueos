"""Outbound sync: push only entities whose content changed since the last successful push."""
import hashlib
import json

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import Company, SyncHistory


def company_payload(c: Company) -> dict:
    return {"name": c.name, "domain": c.domain, "industry": c.industry, "employees": c.employees, "country": c.country}


def sync_companies(db: Session, target: str, push) -> dict:
    """`push(company_id, payload)` raises on failure. Failed pushes are retried on the next run."""
    ok = failed = skipped = 0
    for c in db.scalars(select(Company)):
        payload = company_payload(c)
        h = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()
        last = db.scalar(select(SyncHistory).where(SyncHistory.target == target, SyncHistory.entity == "company",
                                                   SyncHistory.entity_id == c.id, SyncHistory.status == "ok")
                         .order_by(SyncHistory.id.desc()))
        if last and last.payload_hash == h:
            skipped += 1
            continue
        try:
            push(c.id, payload)
            db.add(SyncHistory(target=target, entity="company", entity_id=c.id, status="ok", payload_hash=h)); ok += 1
        except Exception as e:
            db.add(SyncHistory(target=target, entity="company", entity_id=c.id, status="failed", detail=str(e), payload_hash=h)); failed += 1
    db.commit()
    return {"ok": ok, "failed": failed, "skipped_unchanged": skipped}
