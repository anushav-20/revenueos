# Changelog

## 0.1.0

- Initial release: connectors; ingestion; entity resolution; conflict resolution; data quality, and more. See the README for the full feature list.

## 0.2.0

- Added screenshots of the running API.
- Added optional API-key authentication (`API_KEY`, `X-API-Key` header).

## 0.3.0

- Added field-level data lineage, Prometheus pipeline metrics, an Airflow DAG with a freshness gate, signed webhooks and Celery retries.
- Added tests for lineage, metrics, jobs, the HubSpot connector over HTTP, the Airflow DAG and PostgreSQL (CI jobs).
