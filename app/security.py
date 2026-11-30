"""Authentication.

* `API_KEY` (optional): require an `X-API-Key` header on every route except /health and /metrics.
* `WEBHOOK_SECRETS` (optional, e.g. `hubspot=abc,outreach=def`): require a valid signature on /webhooks/{source} for each
  configured source: HubSpot v3 (`X-HubSpot-Signature-v3`) for `hubspot`, `X-Signature: sha256=<hex HMAC of body>` otherwise.
  A signed source does not need the API key (the signature is the credential).
"""
import base64
import hashlib
import hmac
import time

from fastapi import Depends, HTTPException, Request
from fastapi.security import APIKeyHeader

from .config import settings

PUBLIC_PATHS = {"/health", "/metrics"}
_header = APIKeyHeader(name="X-API-Key", auto_error=False, description="Required only when API_KEY is configured")


def sign(secret: str, body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def hubspot_v3_valid(secret: str, method: str, uri: str, body: bytes, timestamp: str, signature: str,
                     now: float | None = None, tolerance: int = 300) -> bool:
    try:
        if abs((now or time.time()) * 1000 - float(timestamp)) / 1000 > tolerance:
            return False
    except ValueError:
        return False
    digest = hmac.new(secret.encode(), method.encode() + uri.encode() + body + timestamp.encode(), hashlib.sha256).digest()
    return hmac.compare_digest(base64.b64encode(digest).decode(), signature or "")


def _signed_source(path: str) -> str | None:
    parts = path.strip("/").split("/")
    return parts[1] if len(parts) == 2 and parts[0] == "webhooks" and parts[1] in settings.webhook_secrets else None


def require_api_key(request: Request, supplied: str | None = Depends(_header)) -> None:
    key, path = settings.api_key, request.url.path
    if not key or path in PUBLIC_PATHS or _signed_source(path):
        return
    if not supplied or not hmac.compare_digest(supplied.encode(), key.encode()):
        raise HTTPException(401, "invalid or missing API key", headers={"WWW-Authenticate": "ApiKey"})


async def verify_webhook(source: str, request: Request) -> None:
    secret = settings.webhook_secrets.get(source)
    if not secret:
        return
    body = await request.body()
    if source == "hubspot":
        base = (settings.public_base_url or str(request.base_url)).rstrip("/")
        uri = base + request.url.path + (f"?{request.url.query}" if request.url.query else "")
        ok = hubspot_v3_valid(secret, request.method, uri, body, request.headers.get("X-HubSpot-Request-Timestamp", ""),
                              request.headers.get("X-HubSpot-Signature-v3", ""))
    else:
        ok = hmac.compare_digest(sign(secret, body), request.headers.get("X-Signature", ""))
    if not ok:
        raise HTTPException(401, "invalid webhook signature")
