# RevenueOS — Unified Revenue Data Infrastructure

[![CI](https://github.com/anushav-20/revenueos/actions/workflows/ci.yml/badge.svg)](https://github.com/anushav-20/revenueos/actions/workflows/ci.yml)
![Tests](https://img.shields.io/badge/tests-22%20total-brightgreen)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.11x-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Claude](https://img.shields.io/badge/Claude-API-D97757)

**🔗 Live demo:** none. This is a backend service. Clone it and run `pytest -q`, or start the API and open `/docs` for the interactive Swagger UI.

RevenueOS connects CRM, outreach, product analytics and activity data into one reliable database. It has five parts:

1. **Connectors:** incremental, paginated, rate-limit-aware ingestion plus webhooks.
2. **Unified model:** companies, contacts, opportunities and activities linked together, with every source id remembered.
3. **Data quality:** de-duplication, email validation, quality scores and field-level conflict resolution.
4. **Operations:** pipeline run history, data-freshness checks, alerts, sync history and an audit log.
5. **Revenue intelligence:** funnel, conversion, win rate, sales cycle and engagement reports.

> **Stack:** Python 3.12 · FastAPI · SQLAlchemy 2 · PostgreSQL · Pandas · RapidFuzz · Apache Airflow 3 (DAG) · Celery + Redis · Claude API · HubSpot API · Prometheus + Grafana · Docker · Pytest · GitHub Actions

**Two ways to run it:**

| Mode | What runs | Use it for |
| --- | --- | --- |
| **Offline mode** (default) | SQLite, fake connectors in tests, rule-based enrichment | Reviewers: clone and run `pytest` |
| **Live mode** | Postgres, an Airflow DAG or Celery beat, HubSpot and REST connectors | Real scheduled ingestion |

---

## Contents

- [Why I built this](#why-i-built-this)
- [Screenshots](#screenshots)
- [Features](#features)
- [How it works (diagrams)](#how-it-works)
- [Quick start](#quick-start)
- [API reference](#api-reference)
- [Scripts](#scripts)
- [Project structure](#project-structure)
- [Testing](#testing)
- [Verification status](#verification-status)
- [Security](#security)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Future improvements](#future-improvements)
- [Further documentation](#further-documentation)

## Why I built this

I built RevenueOS for a very common problem: five tools hold five versions of the truth. The project shows how to pull them into one trusted store, decide which value wins when sources disagree, and know when the pipelines are broken.

- **Idempotent ingestion:** an external-id map means re-running a job never creates duplicates.
- **Incremental by design:** each connector keeps a high-water mark and resumes from it.
- **Explicit conflict rules:** the highest-priority source wins, ties go to the newest value, and every override is logged.
- **Resilient:** a bad record is counted and skipped, a rate limit is waited out, and a failing page is retried without redoing finished pages.
- **Observable:** run history, freshness, failure alerts and an audit trail.

## Screenshots

These are real screenshots of the running API: Swagger UI (`/docs`) calling the endpoints against seeded demo data (Claude is not configured, so AI fields come from the built-in fallbacks).

| API overview (Swagger UI) | Webhook ingestion |
| --- | --- |
| ![API overview (Swagger UI)](docs/screenshots/api-overview.webp) | ![Webhook ingestion](docs/screenshots/webhook-ingest.webp) |

| Field-level conflict log | Data quality report |
| --- | --- |
| ![Field-level conflict log](docs/screenshots/conflicts.webp) | ![Data quality report](docs/screenshots/quality-report.webp) |

| Pipeline run monitoring | Failure and freshness alerts |
| --- | --- |
| ![Pipeline run monitoring](docs/screenshots/pipeline-monitoring.webp) | ![Failure and freshness alerts](docs/screenshots/alerts.webp) |

| Revenue analytics: funnel and win rate | |
| --- | --- |
| ![Revenue analytics: funnel and win rate](docs/screenshots/revenue-analytics.webp) | |

## Features

| Area | What it does |
| --- | --- |
| **Connectors** | HubSpot and a config-driven REST connector, token-bucket throttling, 429 handling |
| **Ingestion** | Pagination, incremental cursor, per-record error isolation, retry with backoff |
| **Entity resolution** | Match by external id, domain, then exact or fuzzy name; contacts by email |
| **Conflict resolution** | Per-field source priority and recency; `/conflicts` shows what was kept and rejected |
| **Data lineage** | `lineage_events` records every `set`, `override` and `rejected` field value with old and new value, source, external id and pipeline run. `/lineage/{company|contact}/{id}` shows where each value came from; `/runs/{id}/lineage` shows everything one run changed |
| **Data quality** | Email validation (including disposable domains), completeness scores, `/quality/report` |
| **AI enrichment** | Industry classification, company summary, activity categorisation (Claude with rule-based fallback; the answer must be an allowed label) |
| **Airflow DAG** | `dags/revenueos_ingest.py`: hourly, one mapped task per source with 3 retries and exponential backoff, then a quality refresh, then a freshness gate that fails the run when data is stale or a source failed |
| **Monitoring** | Run history, freshness and failure alerts via the API, plus Prometheus metrics: `revenueos_pipeline_runs_total`, `_records_total`, `_duration_seconds`, `revenueos_source_freshness_minutes` |
| **Signed webhooks** | `WEBHOOK_SECRETS` enables per-source signature checks (HubSpot v3 for `hubspot`, HMAC for the rest) |
| **Outbound sync** | `app/sync.py` pushes only changed records, records failures and retries them on the next run (library function, not exposed as an endpoint) |
| **Revenue intelligence** | `/analytics/revenue`: funnel, conversion, win rate, cycle time, by-source results, top engaged accounts |

## How it works

This section explains the system with diagrams. GitHub renders them automatically.

### 1. The big picture

```mermaid
flowchart LR
    H([HubSpot]) --> C
    O([Outreach tool]) --> C
    P([Product analytics]) --> C
    AF[[Airflow DAG<br/>hourly, retries]] --> C
    WH([Signed webhooks]) --> M
    C[Connectors<br/>paginate · throttle · retry] --> M[Merge engine<br/>match + resolve conflicts]
    M --> DB[(PostgreSQL)]
    M --> LIN[(Lineage events<br/>source + run)]
    M --> AI[AI enrichment]
    DB --> Q[Quality scores]
    DB --> SY[Outbound sync]
    DB --> AN[Revenue analytics]
    C --> MON[[Run history · freshness · alerts]]
    MON --> PR[Prometheus metrics]
    AF --> G{Freshness gate}
    G -- stale or failed --> FAIL([DAG run fails])
```

Every source feeds the same merge engine, whether it arrives by scheduled pull or by webhook, so the same matching and conflict rules always apply.

### 2. Resolving a conflict between two sources

```mermaid
flowchart TB
    N[Incoming value<br/>from source B] --> E{Existing value<br/>different?}
    E -- no --> K[Keep as is]
    E -- yes --> PR{Higher source<br/>priority?}
    PR -- yes --> W[Overwrite]
    PR -- no --> EQ{Same priority<br/>and newer?}
    EQ -- yes --> W
    EQ -- no --> KEEP[Keep existing]
    W --> L[(Log conflict:<br/>kept, rejected, sources)]
    KEEP --> L
```

## Quick start

Requires Python 3.12 or newer. No API keys are needed for the offline mode.

```bash
pip install -r requirements-dev.txt
pytest -q
uvicorn app.main:app --reload
curl -XPOST localhost:8000/webhooks/hubspot -H 'content-type: application/json' \
  -d '[{"entity":"company","id":"1","data":{"name":"Acme Inc","domain":"acme.com","employees":120}}]'
curl localhost:8000/companies
curl localhost:8000/quality/report
```

Interactive API docs are served at `http://localhost:8000/docs`. To require a key, start with `API_KEY=mysecret` and send `-H 'X-API-Key: mysecret'`.

## API reference

Interactive docs: `/docs` (Swagger UI) and `/openapi.json`. Send `X-API-Key` when `API_KEY` is set.

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/health`, `/metrics` | Liveness and Prometheus metrics (public) |
| POST | `/webhooks/{source}` | Receive `[{entity, id, data}]` events (signed when a secret is set) |
| GET | `/companies`, `/contacts` | Unified records with quality scores |
| GET | `/quality/report` | Quality metrics, invalid emails, incomplete companies |
| GET | `/conflicts` | What was kept and rejected, and from which source |
| GET | `/lineage/{company|contact}/{id}` | Field history (`?field=employees`) |
| GET | `/runs/{id}/lineage` | Everything one pipeline run changed |
| GET | `/monitoring/pipelines`, `/monitoring/freshness`, `/monitoring/alerts` | Run stats, data freshness, failure and staleness alerts |
| GET | `/sync/history`, `/audit` | Sync results and audit trail |
| GET | `/analytics/revenue` | Funnel, win rate, cycle time, by-source results |

```bash
curl -XPOST localhost:8000/webhooks/hubspot -H 'content-type: application/json' \
  -d '[{"entity":"company","id":"1","data":{"name":"Acme Inc","domain":"acme.com","employees":120}}]'
curl localhost:8000/companies
curl 'localhost:8000/lineage/company/1?field=employees'   # which source set it, and when
curl localhost:8000/monitoring/alerts
curl localhost:8000/analytics/revenue
```

## Scripts

| Command | Description |
| --- | --- |
| `pytest -q` | Run all tests (Postgres and Airflow tests skip unless configured) |
| `uvicorn app.main:app --reload` | Start the API |
| `celery -A app.tasks.celery worker --beat` | Scheduled ingestion without Airflow |
| `pip install -r requirements-airflow.txt` | Install Airflow to run the DAG and its test |
| `docker compose up --build` | API, worker, Postgres, Redis, Prometheus, Grafana |

## Project structure

```text
app/connectors/           # Base connector, token bucket, HubSpot and REST connectors
app/pipeline.py           # Incremental ingestion with retry, run records and Prometheus metrics
app/merge.py              # Entity resolution, conflict resolution and lineage
app/jobs.py               # Ingest, quality and freshness-gate jobs shared by Celery and Airflow
dags/revenueos_ingest.py  # Airflow DAG
app/quality.py            # Validation and quality scores
app/ai.py                 # Industry, summary and activity classification
app/sync.py               # Outbound change-only sync
app/monitoring.py         # Freshness and alerts
app/analytics.py          # Funnel and revenue reports
app/security.py           # API key and webhook signatures
app/models.py             # Unified schema, lineage, sync state, run history, audit
app/main.py               # FastAPI routes, webhooks, metrics
tests                     # Pytest suite (Postgres and Airflow tests are separate CI jobs)
```

## Architecture

- `app/connectors/`: Base connector, token bucket, HubSpot and REST connectors
- `app/pipeline.py`: Incremental ingestion with retry, run records and Prometheus metrics
- `app/merge.py`: Entity resolution, conflict resolution and lineage
- `app/jobs.py`: Ingest, quality and freshness-gate jobs shared by Celery and Airflow
- `dags/revenueos_ingest.py`: Airflow DAG
- `app/quality.py`: Validation and quality scores
- `app/ai.py`: Industry, summary and activity classification
- `app/sync.py`: Outbound change-only sync
- `app/monitoring.py`: Freshness and alerts
- `app/analytics.py`: Funnel and revenue reports
- `app/security.py`: API key and webhook signatures
- `app/models.py`: Unified schema, lineage, sync state, run history, audit
- `app/main.py`: FastAPI routes, webhooks, metrics
- `tests`: Pytest suite (Postgres and Airflow tests are separate CI jobs)

More detail, including the reasoning behind the main choices, is in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Testing

**22 automated tests**: 20 run in the main CI job, 1 needs PostgreSQL and 1 needs Airflow, each in its own CI job.

| Layer | What is checked |
| --- | --- |
| **Entity resolution** | Cross-source duplicates merge; priority conflict resolution; lower priority never overrides |
| **Ingestion** | Pagination, incremental cursor, retry, rate limits, idempotent re-runs, bad-record isolation |
| **Lineage** | `set` → `override` → `rejected` with old and new values, source and run id; webhook changes traced to a webhook run; per-run change summary; 404s |
| **Metrics** | Prometheus exposes run, record, duration and freshness series after a run |
| **Jobs and Celery** | Ingest job, quality refresh, freshness gate fails on a failed source; Celery task retries twice then succeeds |
| **HubSpot** (mock HTTP transport) | Pagination, 429 with `Retry-After` honoured, bearer token, cursor saved for the next run |
| **Signed webhooks** | Per-source secrets; unsigned source still needs the API key; HubSpot v3 signature helper |
| **Reliability and quality** | Permanent failure raises an alert; email validity, AI classification, quality report; Claude path with a fake client |
| **Sync, monitoring, analytics** | Only changed records pushed, failures retried, freshness, audit, funnel and win rate |
| **Authentication** | Off by default; 401 for a missing or wrong key; public paths stay public |
| **Airflow DAG** (CI job) | DagBag imports with no errors; tasks, retries, exponential backoff, `catchup=False`, dependencies |
| **PostgreSQL** (CI job) | Incremental ingestion, conflicts, lineage and idempotency on a real PostgreSQL |

```bash
pytest -q
```

Tests run offline against in-memory SQLite. Claude is replaced by a fake client and HubSpot, Slack and Gmail by mock HTTP transports; nothing in the suite calls a real external service.

## Verification status

What has been proven, and how. Anything marked "never run" works against fakes only.

| Area | Status |
| --- | --- |
| Ingestion, conflicts, lineage, quality, analytics, metrics | Tests pass locally and in CI |
| Airflow DAG | Parsed by real Airflow 3.4 (DagBag) in a test and in its own CI job. Never scheduled on a running Airflow server |
| PostgreSQL | Tested in the CI `postgres` job; the schema also compiles against the PostgreSQL dialect locally |
| HubSpot connector | Pagination, rate limits and cursors tested with a mock HTTP transport; never run against a real HubSpot account |
| Claude API | Wiring and label validation tested with a fake client; never called for real |

## Security

- Secrets come from environment variables; none are committed.
- **API key authentication:** set `API_KEY` and every route except `/health`, `/metrics` and the docs requires an `X-API-Key` header (constant-time comparison). Off by default. Use **Authorize** in Swagger UI.
- **Webhook signatures:** `WEBHOOK_SECRETS=hubspot=...,outreach=...` requires a valid signature for those sources (HubSpot v3 for `hubspot`, `X-Signature: sha256=<HMAC>` otherwise); a signed source does not need the API key.
- SQLAlchemy parameterised queries; webhook bodies are handled per record so one bad event cannot break a batch.
- Every ingest and webhook writes an audit entry and lineage events.
- **Not included yet:** per-user accounts.

## Configuration

All configuration is read from environment variables in `app/config.py`. Copy `.env.example` to `.env` to start.

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `sqlite:///./revenueos.db` | Database connection |
| `API_KEY` | _(empty)_ | Empty = no authentication |
| `WEBHOOK_SECRETS` | _(empty)_ | `source=secret,...` enables signature checks per source |
| `PUBLIC_BASE_URL` | _(empty)_ | Public URL used to verify HubSpot signatures behind a proxy |
| `ANTHROPIC_API_KEY` | _(empty)_ | Empty = rule-based enrichment |
| `HUBSPOT_TOKEN` | _(empty)_ | HubSpot private-app token |
| `REVENUEOS_SOURCES` | `hubspot` | Sources the Airflow DAG ingests (comma separated) |
| `REDIS_URL` | `redis://localhost:6379/0` | Celery broker |

## Deployment

- **Docker:** `docker build -t revenueos .` builds the API image; `docker compose up --build` starts the full stack.
- **AWS:** the same image runs on ECS Fargate or App Runner. Use RDS PostgreSQL for `DATABASE_URL` and ElastiCache Redis for `REDIS_URL`, and run the worker as a second service from the same image.
- **Monitoring:** Prometheus scrapes `/metrics` (see `monitoring/prometheus.yml`); add it as a Grafana data source.
- **CI:** `.github/workflows/ci.yml` runs the tests and builds the Docker image.

## Extending the project

- **New source system:** subclass the base connector in `app/connectors/` (rate limiting and retries come from the base class).
- **New quality rule:** add it to `app/quality.py`.
- **New report:** add a function in `app/analytics.py` and a route in `app/main.py`.

## Future improvements

1. **Per-user accounts** for the API.
2. **Alembic migrations** and incremental materialised views for analytics.
3. **Vendor connectors** for outreach and product analytics (the REST connector is generic today).
4. **Delete handling** and slowly-changing history for companies.
5. **Grafana dashboards** committed as JSON.
6. **Run the DAG on a real Airflow deployment** with alerting callbacks.

## Further documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md): layers, data flow and the main design choices
- [`docs/DECISIONS.md`](docs/DECISIONS.md): architecture decision records
- [`CONTRIBUTING.md`](CONTRIBUTING.md): workflow and pull request checklist
- [`CHANGELOG.md`](CHANGELOG.md)
