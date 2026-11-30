"""Config-driven JSON/REST connector for outreach and product-analytics tools."""
import httpx

from .base import Connector, Page, RateLimited, Record


class RestConnector(Connector):
    def __init__(self, source: str, url: str, entity: str, priority: int = 2, token: str | None = None,
                 id_field: str = "id", ts_field: str = "updated_at", results_key: str = "results",
                 client: httpx.Client | None = None):
        self.source, self.url, self.entity, self.priority = source, url, entity, priority
        self.id_field, self.ts_field, self.results_key, self.token = id_field, ts_field, results_key, token
        self.http = client or httpx.Client(timeout=20)

    def fetch(self, cursor, since):
        params = {k: v for k, v in {"cursor": cursor, "updated_since": since}.items() if v}
        r = self.http.get(self.url, params=params, headers={"Authorization": f"Bearer {self.token}"} if self.token else {})
        if r.status_code == 429:
            raise RateLimited(float(r.headers.get("Retry-After", 2)))
        r.raise_for_status()
        body = r.json()
        items = body.get(self.results_key, [])
        return Page([Record(self.entity, str(i[self.id_field]), i) for i in items],
                    body.get("next_cursor"), max((str(i.get(self.ts_field, "")) for i in items), default=None) or None)
