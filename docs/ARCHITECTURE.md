# Architecture

## Overview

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

## Layers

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

## Cross-cutting choices

- **Offline-first AI:** every Claude call has a deterministic fallback, so tests and demos need no network.
- **Thin API layer:** routes validate input and call plain functions that take a SQLAlchemy `Session`; the logic is testable without HTTP.
- **Injected clients:** the database session, Claude client and HTTP clients can be swapped in tests (FastAPI dependency overrides, `_client()` hooks, `httpx.MockTransport`).
- **Observability:** Prometheus counters at `/metrics`; state changes are stored as rows (history, audit, steps, lineage or dead letters) rather than only logged.
- **CI:** the main job runs the offline suite; a `postgres` job runs the PostgreSQL tests and an `airflow` job parses the DAG with real Airflow.
