# Architecture

## Overview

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

## Layers

- `app/connectors/`: Base connector, token bucket, HubSpot and REST connectors
- `app/pipeline.py`: Incremental ingestion with retry and run records
- `app/merge.py`: Entity resolution and conflict resolution
- `app/quality.py`: Validation and quality scores
- `app/ai.py`: Industry, summary and activity classification
- `app/sync.py`: Outbound change-only sync
- `app/monitoring.py`: Freshness and alerts
- `app/analytics.py`: Funnel and revenue reports
- `app/models.py`: Unified schema, sync state, run history, audit
- `app/main.py`: FastAPI routes, webhooks, metrics
- `tests`: Pytest suite

## Cross-cutting choices

- **Offline-first AI:** every Claude call has a deterministic fallback, so tests and demos need no network.
- **Thin API layer:** routes validate input and call plain functions that take a SQLAlchemy `Session`; the logic is testable without HTTP.
- **Dependency overrides in tests:** the database session (and external clients) are swapped through FastAPI dependencies.
- **Observability:** Prometheus counters at `/metrics`; state changes are stored as rows (history, audit or step tables) rather than only logged.
