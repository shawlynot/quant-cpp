import gzip
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from shawlynot.quant.collector import trades
from shawlynot.quant.collector.storage import DirectoryStore
from shawlynot.quant.deribit.client import DeribitAPIError, DeribitClient

DAY = date(2026, 12, 1)
T0 = int(datetime(2026, 12, 1, tzinfo=UTC).timestamp() * 1000)
MARKER = "trades/BTC/2026-12-01/_SUCCESS.json"


class Exchange:
    """Serves trades the way the history API does: inclusive range, oldest first."""

    def __init__(self, offsets: list[int], fail_on_call: int | None = None) -> None:
        self.trades = [{"trade_id": str(i), "timestamp": T0 + o} for i, o in enumerate(offsets)]
        self.calls = 0
        self.fail_on_call = fail_on_call

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        if self.calls == self.fail_on_call:
            return httpx.Response(400, json={"error": {"code": 1, "message": "boom"}})
        q: Any = request.url.params
        lo, hi, n = int(q["start_timestamp"]), int(q["end_timestamp"]), int(q["count"])
        match = [t for t in self.trades if lo <= t["timestamp"] <= hi]
        return httpx.Response(
            200, json={"result": {"trades": match[:n], "has_more": len(match) > n}}
        )


async def backfill(exchange: Exchange, root: Path, **kwargs: Any) -> bool:
    async with DeribitClient(transport=httpx.MockTransport(exchange), backoff=0) as client:
        return await trades.backfill_day(
            client, DirectoryStore(root), "BTC", DAY, page_size=3, **kwargs
        )


async def test_pages_a_day_and_counts_each_trade_once(tmp_path: Path) -> None:
    exchange = Exchange([1, 2, 3, 3, 4, 5, 6])

    assert await backfill(exchange, tmp_path)

    marker = json.loads((tmp_path / MARKER).read_bytes())
    assert marker["trades"] == 7
    ids = set()
    for page in marker["pages"]:
        body = (tmp_path / "trades/BTC/2026-12-01" / page["name"]).read_bytes()
        ids.update(t["trade_id"] for t in json.loads(gzip.decompress(body))["result"]["trades"])
    assert len(ids) == 7


async def test_rerun_of_a_finished_day_makes_no_calls(tmp_path: Path) -> None:
    exchange = Exchange([1, 2])
    await backfill(exchange, tmp_path)
    exchange.calls = 0

    assert not await backfill(exchange, tmp_path)
    assert exchange.calls == 0


async def test_crash_mid_day_leaves_no_marker_and_recovers(tmp_path: Path) -> None:
    exchange = Exchange([1, 2, 3, 4, 5], fail_on_call=2)
    with pytest.raises(DeribitAPIError):
        await backfill(exchange, tmp_path)
    assert not (tmp_path / MARKER).exists()

    assert await backfill(exchange, tmp_path)
    assert json.loads((tmp_path / MARKER).read_bytes())["trades"] == 5


async def test_fails_loudly_when_paging_cannot_advance(tmp_path: Path) -> None:
    with pytest.raises(trades.StuckPageError):
        await backfill(Exchange([1, 1, 1, 1]), tmp_path)
    assert not (tmp_path / MARKER).exists()


async def test_refuses_an_unfinished_day(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        await backfill(Exchange([1]), tmp_path, now=datetime(2026, 12, 2, 0, 1, tzinfo=UTC))
