from celery import Celery

from .config import settings
from .connectors.generic import RestConnector
from .connectors.hubspot import HubSpotConnector
from .db import SessionLocal
from .pipeline import run_connector

celery = Celery("revenueos", broker=settings.redis_url, backend=settings.redis_url)
celery.conf.beat_schedule = {"hubspot-hourly": {"task": "revenueos.ingest", "schedule": 3600, "args": ["hubspot"]}}


def build(source: str):
    if source == "hubspot":
        return HubSpotConnector()
    raise KeyError(f"register a connector for {source!r} (see RestConnector)")


@celery.task(name="revenueos.ingest")
def ingest(source: str):
    with SessionLocal() as db:
        r = run_connector(db, build(source))
        return {"status": r.status, "records": r.records}
