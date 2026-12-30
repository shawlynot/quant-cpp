import json

import httpx
import pytest

from shawlynot.quant.deribit.client import Credentials, DeribitAPIError, DeribitClient


def client_for(handler: httpx.MockTransport, **kwargs: object) -> DeribitClient:
    return DeribitClient(transport=handler, backoff=0, **kwargs)  # type: ignore[arg-type]


async def test_raises_on_api_error_without_retrying() -> None:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(400, json={"error": {"code": 11050, "message": "bad_request"}})

    async with client_for(httpx.MockTransport(handler)) as client:
        with pytest.raises(DeribitAPIError):
            await client.get("x", {})
    assert len(calls) == 1


async def test_retries_rate_limit_and_server_errors() -> None:
    replies = [
        httpx.Response(429, json={"error": {"code": 10028, "message": "too_many_requests"}}),
        httpx.Response(502, text="bad gateway"),
        httpx.Response(200, content=b'{"result": [1]}'),
    ]

    async with client_for(httpx.MockTransport(lambda _: replies.pop(0))) as client:
        response = await client.get("x", {})
    assert (response.raw, response.result) == (b'{"result": [1]}', [1])


async def test_authenticates_once_and_sends_the_token() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path.endswith("/public/auth"):
            assert json.loads(request.content)["params"]["client_secret"] == "s3cret"
            return httpx.Response(200, json={"result": {"access_token": "t", "expires_in": 900}})
        return httpx.Response(200, json={"result": []})

    credentials = Credentials("id", "s3cret")
    async with client_for(httpx.MockTransport(handler), credentials=credentials) as client:
        await client.get("x", {})
        await client.get("x", {})

    assert [r.method for r in seen] == ["POST", "GET", "GET"]
    assert all("s3cret" not in str(r.url) for r in seen)
    assert seen[1].headers["Authorization"] == "Bearer t"
    assert "s3cret" not in repr(credentials)
