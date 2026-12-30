import httpx
import pytest

from shawlynot.quant.deribit.client import DeribitAPIError, DeribitClient


async def test_raises_on_api_error() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"jsonrpc": "2.0", "error": {"code": 10009, "message": "not_enough_funds"}},
        )

    transport = httpx.MockTransport(handler)
    client = DeribitClient()
    client._http = httpx.AsyncClient(base_url=client._http.base_url, transport=transport)

    with pytest.raises(DeribitAPIError):
        await client.get_last_trades_by_currency_and_time("BTC", 0, 1)

    await client.aclose()
