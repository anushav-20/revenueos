# Architecture decision records

## ADR 1: Claude with deterministic fallbacks

**Decision:** call Claude only when `ANTHROPIC_API_KEY` is set; otherwise use rule-based logic.
**Why:** tests are fast and repeatable, reviewers can run the project with no keys, and an API outage degrades quality instead of breaking the system.
**Trade-off:** two code paths per AI feature; the fallback is simpler than the model.

## ADR 2: SQLite by default, PostgreSQL in Docker

**Decision:** SQLAlchemy 2 with `DATABASE_URL`; SQLite locally and in tests, PostgreSQL in Compose and production.
**Why:** zero-setup development and tests.
**Trade-off:** schema is created with `create_all`; a production system should use Alembic migrations.

## ADR 3: Business logic in plain functions

**Decision:** FastAPI routes stay thin; logic takes a `Session` and returns plain data.
**Why:** it can be unit-tested directly and reused from Celery tasks, flows and scripts.

## ADR 4: Field-level lineage written at merge time

**Decision:** `_apply` writes a `lineage_events` row for every `set`, `override` and `rejected` value, with source, external id and pipeline run.
**Why:** it answers "where did this value come from and why did it change" without replaying ingestion.
**Trade-off:** one extra row per changed field.

## ADR 5: Jobs as plain functions, Airflow as a thin wrapper

**Decision:** `app/jobs.py` holds ingest, quality and the freshness gate; Celery tasks and the Airflow DAG only call them.
**Why:** the logic is tested without a scheduler, and the scheduler can be swapped.

## ADR 6: Freshness gate fails the DAG run

**Decision:** the last DAG task raises when a source is stale or its last run failed.
**Why:** it turns silent data staleness into a failed run that Airflow alerting can see.
