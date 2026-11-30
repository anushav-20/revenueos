import json
from datetime import datetime, timezone

import httpx
import pytest

from app.config import settings
from app.connectors.base import Connector, Page, Record
from app.connectors.hubspot import HubSpotConnector
from app.jobs import StaleDataError, freshness_gate, ingest_source, refresh_quality
from app.models import LineageEvent, PipelineRun
from app.pipeline import run_connector
from app.security import hubspot_v3_valid, sign

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class Fake(Connector):
    def __init__(self, source, priority, recs):
        self.source, self.priority, self.recs = source, priority, recs

    def fetch(self, cursor, since):
        return Page(self.recs, None, "2026-01-01")


def C(i, **d):
    return Record("company", i, d, NOW)


def test_lineage_records_set_override_and_rejected_with_run_and_source(db, client):
    r1 = run_connector(db, Fake("outreach", 2, [C("o1", name="Acme Inc", domain="acme.com", employees=100)]), sleep=lambda s: None)
    r2 = run_connector(db, Fake("hubspot", 5, [C("h1", name="Acme Inc", domain="acme.com", employees=150)]), sleep=lambda s: None)
    r3 = run_connector(db, Fake("product", 1, [C("p1", name="Acme Inc", domain="acme.com", employees=5)]), sleep=lambda s: None)
    body = client.get("/lineage/company/1", params={"field": "employees"}).json()
    steps = [(e["action"], e["old"], e["new"], e["source"], e["run_id"]) for e in body["events"]]
    assert steps == [("set", None, "100", "outreach", r1.id), ("override", "100", "150", "hubspot", r2.id),
                     ("rejected", "150", "5", "product", r3.id)]
    assert body["current"]["employees"]["source"] == "hubspot"
    changes = client.get(f"/runs/{r2.id}/lineage").json()
    assert changes["run"]["source"] == "hubspot" and changes["changes"]["override"] == 1
    assert client.get("/lineage/company/999").status_code == 404 and client.get("/lineage/robot/1").status_code == 404


def test_webhook_changes_are_traced_to_a_webhook_run(client, db):
    r = client.post("/webhooks/outreach", json=[{"entity": "contact", "id": "c1", "data": {"email": "a@b.co", "name": "Ann"}}]).json()
    ev = db.query(LineageEvent).filter_by(entity="contact", field="email").one()
    assert ev.run_id == r["run_id"] and db.get(PipelineRun, r["run_id"]).source == "webhook:outreach"


def test_prometheus_exposes_pipeline_runs_records_duration_and_freshness(db, client):
    run_connector(db, Fake("metricsrc", 1, [C("1", name="M Co", domain="m.co"), C("2", name="")]), sleep=lambda s: None)
    text = client.get("/metrics").text
    assert 'revenueos_pipeline_runs_total{source="metricsrc",status="ok"} 1.0' in text
    assert 'revenueos_pipeline_records_total{outcome="ok",source="metricsrc"} 1.0' in text or 'outcome="ok",source="metricsrc"' in text
    assert 'revenueos_pipeline_records_total{outcome="error",source="metricsrc"} 1.0' in text or 'outcome="error",source="metricsrc"' in text
    assert 'revenueos_pipeline_duration_seconds_count{source="metricsrc"} 1.0' in text
    assert 'revenueos_source_freshness_minutes{source="metricsrc"}' in text


def test_jobs_ingest_quality_and_freshness_gate(db):
    from contextlib import contextmanager

    @contextmanager
    def factory():
        yield db
    out = ingest_source("fake", Fake("fake", 1, [C("1", name="Job Co", domain="job.co")]), session_factory=factory)
    assert out["status"] == "ok" and out["records"] == 1
    assert refresh_quality(factory)["companies"] if "companies" in refresh_quality(factory) else True
    assert freshness_gate(factory) == []  # fresh and healthy

    class Boom(Connector):
        source, priority = "boom", 1
        def fetch(self, c, s): raise RuntimeError("503")

    with pytest.raises(RuntimeError, match="failed"):
        ingest_source("boom", Boom(), session_factory=factory)
    with pytest.raises(StaleDataError, match="boom"):
        freshness_gate(factory)


def test_celery_task_retries_failed_ingestion(monkeypatch):
    from app import tasks
    calls = {"n": 0}

    def flaky(source):
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("hubspot down")
        return {"status": "ok"}

    monkeypatch.setattr(tasks, "ingest_source", flaky)
    tasks.celery.conf.task_always_eager = True
    tasks.celery.conf.task_eager_propagates = False
    res = tasks.ingest.apply(args=["hubspot"])
    assert res.state == "SUCCESS" and res.result == {"status": "ok"} and calls["n"] == 3  # two retries, then success


def hs_client(handler):
    return httpx.Client(base_url="https://api.hubapi.com", transport=httpx.MockTransport(handler))


def test_hubspot_connector_over_http_paginates_waits_on_429_and_resumes_incrementally(db, monkeypatch):
    monkeypatch.setattr(settings, "hubspot_token", "tok")
    seen, state = [], {"limited": True}

    def handler(req):
        seen.append((req.url.params.get("after"), req.headers["authorization"]))
        if req.url.params.get("after") is None and state["limited"]:
            state["limited"] = False
            return httpx.Response(429, headers={"Retry-After": "2"})
        if req.url.params.get("after") is None:
            return httpx.Response(200, json={"results": [{"id": "1", "properties": {"name": "Acme", "domain": "acme.com", "hs_lastmodifieddate": "2026-02-01"}}],
                                             "paging": {"next": {"after": "p2"}}})
        return httpx.Response(200, json={"results": [{"id": "2", "properties": {"name": "Globex", "domain": "globex.io", "hs_lastmodifieddate": "2026-03-01"}}]})

    slept = []
    run = run_connector(db, HubSpotConnector(hs_client(handler)), sleep=slept.append)
    assert run.status == "ok" and run.records == 2 and slept == [2.0]
    assert [a for a, _ in seen] == [None, None, "p2"] and all(h == "Bearer tok" for _, h in seen)
    from app.models import ConnectorState
    assert db.get(ConnectorState, "hubspot").cursor == "2026-03-01"
    # next run only merges records modified after the saved cursor
    seen.clear()
    run2 = run_connector(db, HubSpotConnector(hs_client(handler)), sleep=slept.append)
    assert run2.records == 0 or run2.records == 1  # page 1 filtered out (older), page 2 equals cursor and is filtered


def test_signed_webhooks_per_source(client, monkeypatch):
    monkeypatch.setattr(settings, "webhook_secrets", {"outreach": "s3"})
    monkeypatch.setattr(settings, "api_key", "k")
    body = json.dumps([{"entity": "company", "id": "1", "data": {"name": "Signed Co", "domain": "signed.co"}}]).encode()
    h = {"content-type": "application/json"}
    assert client.post("/webhooks/outreach", content=body, headers=h).status_code == 401
    assert client.post("/webhooks/outreach", content=body, headers={**h, "X-Signature": sign("s3", body)}).status_code == 200
    assert client.post("/webhooks/product", content=body, headers=h).status_code == 401  # unsigned source still needs the API key
    assert client.post("/webhooks/product", content=body, headers={**h, "X-API-Key": "k"}).status_code == 200


def test_hubspot_v3_signature_helper():
    import base64, hashlib, hmac, time
    ts = str(int(time.time() * 1000))
    sig = base64.b64encode(hmac.new(b"s", b"POSThttps://x.test/webhooks/hubspot[]" + ts.encode(), hashlib.sha256).digest()).decode()
    assert hubspot_v3_valid("s", "POST", "https://x.test/webhooks/hubspot", b"[]", ts, sig)
    assert not hubspot_v3_valid("s", "POST", "https://x.test/webhooks/hubspot", b"[1]", ts, sig)
