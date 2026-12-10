import logging
import time

import requests

# Adjust this import to match where your config lives
from producer.config import FT_CLIENT_ID, FT_CLIENT_SECRET, FT_SCOPE, FT_TOKEN_URL

log = logging.getLogger(__name__)


class ApiUnavailable(Exception):
    """Raised when France Travail is down, rate limiting, or under maintenance."""


class TokenManager:
    def __init__(self):
        self._token: str | None = None
        self._expires_at: float = 0.0

    def get_token(self) -> str:
        # Refresh 30 seconds before expiry to avoid using a stale token
        if time.time() >= self._expires_at - 30:
            self._refresh()
        return self._token

    def _refresh(self):
        log.info("Fetching new OAuth2 token ...")
        resp = requests.post(
            FT_TOKEN_URL,
            data={
                "grant_type":    "client_credentials",
                "client_id":     FT_CLIENT_ID,
                "client_secret": FT_CLIENT_SECRET,
                "scope":         FT_SCOPE,
            },
            timeout=15,
        )

        # During maintenance the API can return an HTML page with a 200 status,
        # so check the content type and body before trying to parse JSON
        content_type = resp.headers.get("content-type", "")
        if (
            resp.status_code in (429, 502, 503, 504)
            or "html" in content_type
            or "maintenance" in resp.text[:2000].lower()
        ):
            raise ApiUnavailable(
                f"status={resp.status_code} content-type={content_type} "
                f"body={resp.text[:150]!r}"
            )

        # 401 and 403 (bad credentials) still surface as real errors
        resp.raise_for_status()

        payload = resp.json()
        self._token = payload["access_token"]
        self._expires_at = time.time() + payload.get("expires_in", 1400)
        log.info("Token acquired (expires in %s s).", payload.get("expires_in"))