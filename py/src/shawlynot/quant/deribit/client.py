"""Thin async client for Deribit's REST API."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any

import httpx

DEFAULT_BASE_URL = "https://www.deribit.com/api/v2"
HISTORY_BASE_URL = "https://history.deribit.com/api/v2"

MAX_ATTEMPTS = 6
TOO_MANY_REQUESTS = 10028
INVALID_TOKEN = 13009
# Refresh this long before the token really expires.
TOKEN_MARGIN_SECONDS = 60.0

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Credentials:
    client_id: str
    client_secret: str = field(repr=False)


@dataclass(frozen=True)
class Response:
    """The body exactly as Deribit sent it, plus its decoded `result`."""

    raw: bytes
    result: Any


class DeribitAPIError(RuntimeError):
    def __init__(self, method: str, error: dict[str, Any]) -> None:
        super().__init__(f"Deribit API error calling {method}: {error}")
        self.method = method
        self.error = error


class DeribitClient:
    """Authenticates when given credentials. Requests are not rate limited here;
    a rejected or failed request is retried with exponential backoff."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        credentials: Credentials | None = None,
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        backoff: float = 1.0,
    ) -> None:
        self._http = httpx.AsyncClient(base_url=base_url, timeout=timeout, transport=transport)
        self._credentials = credentials
        self._backoff = backoff
        self._token: str | None = None
        self._token_expiry = 0.0

    async def __aenter__(self) -> DeribitClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def get(self, method: str, params: dict[str, Any]) -> Response:
        """`GET /public/{method}`."""
        attempt = 1
        while True:
            try:
                headers = await self._auth_headers()
                response = await self._http.get(f"/public/{method}", params=params, headers=headers)
                return self._decode(method, response)
            except (httpx.HTTPError, DeribitAPIError) as error:
                if attempt == MAX_ATTEMPTS or not self._retryable(error):
                    raise
                log.warning("%s failed (attempt %d): %s", method, attempt, error)
                await asyncio.sleep(self._backoff * 2 ** (attempt - 1))
                attempt += 1

    async def _auth_headers(self) -> dict[str, str]:
        if self._credentials is None:
            return {}
        if self._token is None or time.monotonic() >= self._token_expiry:
            # POST, so the secret never appears in a URL (and so in logs).
            response = await self._http.post(
                "/public/auth",
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "public/auth",
                    "params": {
                        "grant_type": "client_credentials",
                        "client_id": self._credentials.client_id,
                        "client_secret": self._credentials.client_secret,
                    },
                },
            )
            result = self._decode("auth", response).result
            self._token = result["access_token"]
            self._token_expiry = time.monotonic() + result["expires_in"] - TOKEN_MARGIN_SECONDS
        return {"Authorization": f"Bearer {self._token}"}

    def _decode(self, method: str, response: httpx.Response) -> Response:
        # Deribit puts its error object in the body of 4xx responses too.
        try:
            body = response.json()
        except ValueError:
            body = None
        if isinstance(body, dict) and "error" in body:
            raise DeribitAPIError(method, body["error"])
        response.raise_for_status()
        if not isinstance(body, dict) or "result" not in body:
            raise DeribitAPIError(method, {"message": "response has no result"})
        return Response(response.content, body["result"])

    def _retryable(self, error: Exception) -> bool:
        if isinstance(error, DeribitAPIError):
            code = error.error.get("code")
            if code == INVALID_TOKEN:
                self._token = None
                return True
            return code == TOO_MANY_REQUESTS
        if isinstance(error, httpx.HTTPStatusError):
            status = error.response.status_code
            return status == 429 or status >= 500
        return isinstance(error, httpx.TransportError)
