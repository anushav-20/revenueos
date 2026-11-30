import httpx

from ..config import settings
from .base import Connector, Page, RateLimited, Record


class HubSpotConnector(Connector):
    source, priority = "hubspot", 5

    def __init__(self, client: httpx.Client | None = None):
        self.http = client or httpx.Client(base_url="https://api.hubapi.com", timeout=20)

    def fetch(self, cursor, since):
        params = {"limit": 100, "properties": "name,domain,industry,numberofemployees,country,hs_lastmodifieddate"}
        if cursor:
            params["after"] = cursor
        r = self.http.get("/crm/v3/objects/companies", params=params,
                          headers={"Authorization": f"Bearer {settings.hubspot_token}"})
        if r.status_code == 429:
            raise RateLimited(float(r.headers.get("Retry-After", 2)))
        r.raise_for_status()
        body = r.json()
        recs = [Record("company", str(x["id"]), {
            "name": x["properties"].get("name"), "domain": x["properties"].get("domain"),
            "industry": x["properties"].get("industry"), "employees": x["properties"].get("numberofemployees"),
            "country": x["properties"].get("country")}) for x in body.get("results", [])
            if not since or x["properties"].get("hs_lastmodifieddate", "") > since]
        nxt = body.get("paging", {}).get("next", {}).get("after")
        return Page(recs, nxt, max((x["properties"].get("hs_lastmodifieddate", "") for x in body.get("results", [])), default=None))
