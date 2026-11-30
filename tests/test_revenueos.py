from datetime import datetime, timedelta, timezone

from app.connectors.base import Connector, Page, RateLimited, Record, TokenBucket
from app.models import Company, Conflict, Contact, PipelineRun
from app.monitoring import alerts, freshness
from app.pipeline import run_connector
from app.sync import sync_companies

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class Fake(Connector):
    def __init__(self, source, priority, pages, fail_times=0, rate_limit_times=0):
        self.source, self.priority, self.pages = source, priority, pages
        self.fail, self.rl, self.calls, self.seen_since = fail_times, rate_limit_times, 0, []

    def fetch(self, cursor, since):
        self.calls += 1
        self.seen_since.append(since)
        if self.rl:
            self.rl -= 1; raise RateLimited(0)
        if self.fail:
            self.fail -= 1; raise RuntimeError("boom")
        i = int(cursor or 0)
        recs = self.pages[i]
        return Page(recs, str(i + 1) if i + 1 < len(self.pages) else None, "2026-01-0%d" % (i + 1))


def C(i, **d):
    return Record("company", i, d, NOW)


def test_dedupe_across_sources_and_priority_conflict(db):
    run_connector(db, Fake("outreach", 2, [[C("o1", name="Acme Inc", domain="acme.com", employees="100")]]), sleep=lambda s: None)
    run_connector(db, Fake("hubspot", 5, [[C("h1", name="ACME Incorporated", website="https://www.acme.com", employees="150", country="US")]]), sleep=lambda s: None)
    c = db.query(Company).one()
    assert c.employees == 150 and c.country == "US"  # CRM (priority 5) wins
    conf = db.query(Conflict).filter_by(field="employees").one()
    assert (conf.kept_source, conf.rejected_source) == ("hubspot", "outreach")
    # lower-priority later write does not override
    run_connector(db, Fake("product", 1, [[C("p1", name="Acme", domain="acme.com", employees="5")]]), sleep=lambda s: None)
    assert db.query(Company).one().employees == 150
    kept = [c.kept_source for c in db.query(Conflict).filter_by(field="employees")]
    assert kept == ["hubspot", "hubspot"]


def test_incremental_cursor_pagination_retry_and_rate_limit(db):
    f = Fake("hubspot", 5, [[C("1", name="A One", domain="a.com")], [C("2", name="B Two", domain="b.com")]],
             fail_times=1, rate_limit_times=2)
    r = run_connector(db, f, sleep=lambda s: None)
    assert r.status == "ok" and r.records == 2 and r.attempts >= 5
    run_connector(db, f, sleep=lambda s: None)
    assert f.seen_since[-1] == "2026-01-02"  # next run resumes from high-water mark
    assert db.query(Company).count() == 2  # idempotent via external refs


def test_permanent_failure_recorded_and_alerts(db):
    r = run_connector(db, Fake("flaky", 1, [[]], fail_times=99), sleep=lambda s: None)
    assert r.status == "failed" and db.query(PipelineRun).count() == 1
    assert any("flaky" in m and "failed" in m for m in alerts(db))


def test_bad_records_dont_poison_batch(db):
    r = run_connector(db, Fake("s", 1, [[C("1", name="Good Co", domain="good.com"), C("2", name="")]]), sleep=lambda s: None)
    assert r.records == 1 and r.errors == 1


def test_contacts_quality_and_ai_enrichment(db, client):
    run_connector(db, Fake("hubspot", 5, [[C("1", name="Payments Hub", domain="payhub.io", description="online payment processing")]]), sleep=lambda s: None)
    client.post("/webhooks/outreach", json=[
        {"entity": "contact", "id": "c1", "data": {"email": "Jo@PayHub.io", "name": "Jo", "title": "CFO"}},
        {"entity": "contact", "id": "c2", "data": {"email": "x@mailinator.com", "name": "Spam"}},
        {"entity": "activity", "id": "a1", "data": {"kind": "email_replied", "company_domain": "payhub.io"}},
    ])
    comp = client.get("/companies").json()[0]
    assert comp["industry"] == "Fintech" and comp["summary"]
    contacts = {c["email"]: c for c in client.get("/contacts").json()}
    assert contacts["jo@payhub.io"]["email_valid"] and contacts["jo@payhub.io"]["company_id"] == comp["id"]
    assert "x@mailinator.com" not in contacts or not contacts["x@mailinator.com"]["email_valid"]
    assert client.get("/quality/report").json()["avg_company_quality"] > 50


def test_sync_only_pushes_changes_and_retries_failures(db):
    run_connector(db, Fake("hubspot", 5, [[C("1", name="Sync Co", domain="sync.com"), C("2", name="Other Co", domain="o.com")]]), sleep=lambda s: None)
    pushed, fail = [], {"on": True}

    def push(cid, payload):
        if fail["on"] and payload["domain"] == "o.com":
            raise RuntimeError("503")
        pushed.append(cid)

    assert sync_companies(db, "crm", push) == {"ok": 1, "failed": 1, "skipped_unchanged": 0}
    fail["on"] = False
    assert sync_companies(db, "crm", push) == {"ok": 1, "failed": 0, "skipped_unchanged": 1}


def test_freshness_audit_and_revenue_analytics(db, client):
    run_connector(db, Fake("hubspot", 5, [[C("1", name="Won Co", domain="won.com")]]), sleep=lambda s: None)
    fs = freshness(db, NOW.replace(year=2099))
    assert fs[0]["stale"] is True and freshness(db)[0]["stale"] is False
    t = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    client.post("/webhooks/hubspot", json=[
        {"entity": "opportunity", "id": "o1", "data": {"company_domain": "won.com", "stage": "won", "amount": 10000, "created_at": t, "closed_at": datetime.now(timezone.utc).isoformat()}},
        {"entity": "opportunity", "id": "o2", "data": {"company_domain": "won.com", "stage": "lost", "amount": 5000}},
        {"entity": "opportunity", "id": "o3", "data": {"company_domain": "won.com", "stage": "proposal", "amount": 7000}},
    ])
    rep = client.get("/analytics/revenue").json()
    assert rep["funnel"]["revenue"] == 10000 and rep["funnel"]["win_rate"] == 0.5
    assert rep["funnel"]["avg_cycle_days"] == 30
    assert client.get("/audit").json()[0]["action"] == "webhook"
    assert client.get("/monitoring/pipelines").json()[0]["source"] == "hubspot"


def test_token_bucket_throttles():
    t, slept = [0.0], []
    b = TokenBucket(2, burst=1, clock=lambda: t[0], sleep=lambda s: (slept.append(s), t.__setitem__(0, t[0] + s)))
    b.acquire(); b.acquire()
    assert slept and abs(slept[0] - 0.5) < 1e-9
