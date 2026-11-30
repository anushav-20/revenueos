from celery import Celery

from .config import settings
from .jobs import ingest_source

celery = Celery("revenueos", broker=settings.redis_url, backend=settings.redis_url)
celery.conf.beat_schedule = {"hubspot-hourly": {"task": "revenueos.ingest", "schedule": 3600, "args": ["hubspot"]}}


@celery.task(name="revenueos.ingest", bind=True, max_retries=3, retry_backoff=True)
def ingest(self, source: str):
    try:
        return ingest_source(source)
    except RuntimeError as e:
        raise self.retry(exc=e)
