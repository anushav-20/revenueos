"""Runs only when TEST_POSTGRES_URL points at a PostgreSQL server (CI starts one)."""
import os
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

URL = os.getenv("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def pg():
    from app.db import Base, init_db
    eng = create_engine(URL)
    Base.metadata.drop_all(eng)
    init_db(eng)
    s = sessionmaker(bind=eng, expire_on_commit=False)()
    yield s
    s.close()
    Base.metadata.drop_all(eng)


def test_incremental_ingestion_conflicts_and_lineage_on_postgres(pg):
    from app.connectors.base import Connector, Page, Record
    from app.models import Company, Conflict, ConnectorState, ExternalRef, LineageEvent
    from app.pipeline import run_connector
    now = datetime.now(timezone.utc)

    class Fake(Connector):
        def __init__(self, source, priority, recs):
            self.source, self.priority, self.recs = source, priority, recs

        def fetch(self, cursor, since):
            return Page(self.recs, None, "2026-01-01")

    rec = lambda i, **d: Record("company", i, d, now)
    run_connector(pg, Fake("outreach", 2, [rec("o1", name="Acme Inc", domain="acme.com", employees=100)]), sleep=lambda s: None)
    run_connector(pg, Fake("hubspot", 5, [rec("h1", name="Acme Incorporated", domain="acme.com", employees=150)]), sleep=lambda s: None)
    run_connector(pg, Fake("hubspot", 5, [rec("h1", name="Acme Incorporated", domain="acme.com", employees=150)]), sleep=lambda s: None)  # idempotent
    assert pg.query(Company).one().employees == 150 and pg.query(ExternalRef).count() == 2
    assert pg.query(Conflict).filter_by(field="employees").count() == 1
    assert [e.action for e in pg.query(LineageEvent).filter_by(field="employees").order_by(LineageEvent.id)] == ["set", "override"]
    assert pg.get(ConnectorState, "hubspot").cursor == "2026-01-01"
