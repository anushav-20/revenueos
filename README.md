# RevenueOS — Unified Revenue Data Infrastructure

[![CI](https://github.com/anushav-20/revenueos/actions/workflows/ci.yml/badge.svg)](https://github.com/anushav-20/revenueos/actions/workflows/ci.yml)
![Tests](https://img.shields.io/badge/tests-11%20passing-brightgreen)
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

> **Stack:** Python 3.12 · FastAPI · SQLAlchemy 2 · PostgreSQL · Pandas · RapidFuzz · Celery + Redis (Prefect or Airflow compatible) · Claude API · HubSpot API · Prometheus + Grafana · Docker · Pytest · GitHub Actions

**Two ways to run it:**

| Mode | What runs | Use it for |
| --- | --- | --- |
| **Offline mode** (default) | SQLite, fake connectors in tests, rule-based enrichment | Reviewers: clone and run `pytest` |
| **Live mode** | Postgres, Celery beat, HubSpot and REST connectors | Real scheduled ingestion |

---

## Contents

- [Why I built this](#why-i-built-this)
- [Screenshots](#screenshots)
- [Features](#features)
- [How it works (diagrams)](#how-it-works)
- [Quick start](#quick-start)
- [Scripts](#scripts)
- [Project structure](#project-structure)
- [Testing](#testing)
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
| **Data quality** | Email validation (including disposable domains), completeness scores, `/quality/report` |
| **AI enrichment** | Industry classification, company summary, activity categorisation (Claude with rule-based fallback) |
| **Outbound sync** | Pushes only changed records, records failures, retries them on the next run |
| **Monitoring** | `/monitoring/pipelines`, `/monitoring/freshness`, `/monitoring/alerts`, `/audit`, Prometheus |
| **Revenue intelligence** | `/analytics/revenue`: funnel, conversion, win rate, cycle time, by-source results, top engaged accounts |

## How it works

This section explains the system with diagrams. GitHub renders them automatically.

### 1. The big picture

```mermaid
flowchart LR
    H([HubSpot]) --> C
    O([Outreach tool]) --> C
    P([Product analytics]) --> C
    WH([Webhooks]) --> M
    C[Connectors<br/>paginate · throttle · retry] --> M[Merge engine<br/>match + resolve conflicts]
    M --> DB[(Unified database)]
    M --> AI[AI enrichment]
    DB --> Q[Quality scores]
    DB --> SY[Outbound sync]
    DB --> AN[Revenue analytics]
    C --> MON[[Run history · freshness · alerts]]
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

## Scripts

| Command | Description |
| --- | --- |
| `pytest -q` | Run all tests |
| `uvicorn app.main:app --reload` | Start the API |
| `celery -A app.tasks.celery worker --beat` | Run scheduled ingestion |
| `docker compose up --build` | API, worker, Postgres, Redis, Prometheus, Grafana |

## Project structure

```text
app/connectors/    # Base connector, token bucket, HubSpot and REST connectors
app/pipeline.py    # Incremental ingestion with retry and run records
app/merge.py       # Entity resolution and conflict resolution
app/quality.py     # Validation and quality scores
app/ai.py          # Industry, summary and activity classification
app/sync.py        # Outbound change-only sync
app/monitoring.py  # Freshness and alerts
app/analytics.py   # Funnel and revenue reports
app/models.py      # Unified schema, sync state, run history, audit
app/main.py        # FastAPI routes, webhooks, metrics
tests              # Pytest suite
```

## Testing

**11 automated tests** run in CI on every push and pull request.

| Layer | Examples |
| --- | --- |
| **Entity resolution** | Cross-source duplicates merge; priority conflict resolution; lower priority never overrides |
| **Ingestion** | Pagination, incremental cursor, retry, rate limits, idempotent re-runs, bad-record isolation |
| **Reliability** | Permanent failure is recorded and raises an alert |
| **Quality and AI** | Industry classification, email validity, contact-to-company linking, quality report |
| **Sync** | Only changed records are pushed; failures retry next run |
| **Monitoring and analytics** | Freshness, audit log, funnel, win rate, cycle time, pipeline stats, token bucket |
| **Authentication** | Off by default; 401 for a missing or wrong key; `/health`, `/metrics` and docs stay public |

```bash
pytest -q
```

Tests run fully offline against in-memory SQLite. External services (Claude, HubSpot, Slack) are replaced by fakes or by the built-in fallbacks.

## Security

- Secrets come from environment variables; none are committed.
- SQLAlchemy parameterised queries; webhook bodies are handled per record so one bad event cannot break a batch.
- Every ingest and webhook writes an audit entry.
- **API key authentication:** set `API_KEY` and every route except `/health`, `/metrics` and the docs requires an `X-API-Key` header (constant-time comparison). It is off by default for local development. In Swagger UI use the **Authorize** button.
- **Not included yet:** per-source webhook signatures and per-user accounts (see Future improvements).

## Configuration

All configuration is read from environment variables in `app/config.py`. Copy `.env.example` to `.env` to start.

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `sqlite:///./revenueos.db` | Database connection |
| `API_KEY` | _(empty)_ | Empty = no authentication; set to require the `X-API-Key` header |
| `ANTHROPIC_API_KEY` | _(empty)_ | Empty = rule-based enrichment |
| `HUBSPOT_TOKEN` | _(empty)_ | HubSpot private-app token |
| `REDIS_URL` | `redis://localhost:6379/0` | Celery broker |

## Deployment

- **Docker:** `docker build -t revenueos .` builds the API image; `docker compose up --build` starts the full stack.
- **AWS:** the same image runs on ECS Fargate or App Runner. Use RDS PostgreSQL for `DATABASE_URL` and ElastiCache Redis for `REDIS_URL`, and run the worker as a second service from the same image.
- **Monitoring:** Prometheus scrapes `/metrics` (see `monitoring/prometheus.yml`); add it as a Grafana data source.
- **CI:** `.github/workflows/ci.yml` runs the tests and builds the Docker image.

## Future improvements

1. **Per-source webhook signatures and per-user accounts.**
2. **Alembic migrations** and incremental materialised views for analytics.
3. **Outreach and product-analytics connectors** for specific vendors (the REST connector is generic today).
4. **Delete handling** and record history (slowly-changing dimensions).
5. **Grafana dashboards** committed as JSON.
6. **Prefect or Airflow DAG** wrappers around `run_connector`.

## Further documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md): layers, data flow and the main design choices
- [`docs/DECISIONS.md`](docs/DECISIONS.md): architecture decision records
- [`CONTRIBUTING.md`](CONTRIBUTING.md): workflow and pull request checklist
- [`CHANGELOG.md`](CHANGELOG.md)
