import gzip
from pathlib import Path

import httpx

from shawlynot.quant.collector import snapshots
from shawlynot.quant.collector.storage import DirectoryStore
from shawlynot.quant.deribit.client import DeribitClient


async def test_one_failure_does_not_stop_the_others(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params["currency"] == "BTC" and request.url.params["kind"] == "option":
            return httpx.Response(400, json={"error": {"code": 1, "message": "boom"}})
        return httpx.Response(200, content=b'{"result": []}')

    async with DeribitClient(transport=httpx.MockTransport(handler), backoff=0) as client:
        failures = await snapshots.snapshot(client, DirectoryStore(tmp_path), ["BTC", "ETH"])

    files = sorted(tmp_path.rglob("*.json.gz"))
    assert failures == 1
    assert [f.relative_to(tmp_path).parts[:2] for f in files] == [
        ("futures_chain", "BTC"),
        ("futures_chain", "ETH"),
        ("option_chain", "ETH"),
    ]
    assert gzip.decompress(files[0].read_bytes()) == b'{"result": []}'


def test_ticks_are_aligned_to_the_interval() -> None:
    assert snapshots.seconds_to_next_tick(601.0, 300.0) == 299.0
