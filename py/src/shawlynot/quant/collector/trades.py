"""Backfill trades, one UTC day at a time.

A day lands as `trades/{currency}/{date}/page-NNNNN.json.gz` plus `_SUCCESS.json`,
written last. A day with that marker is never requested again; a day without it
is fetched again from the first page. Readers should take the page list from the
marker. Trades sharing a page boundary's millisecond appear in both pages.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
from datetime import UTC, date, datetime, time, timedelta

from shawlynot.quant.collector.storage import Store
from shawlynot.quant.deribit.client import DeribitClient

PAGE_SIZE = 10_000
# How long after midnight a day is treated as complete.
SETTLE = timedelta(minutes=5)

log = logging.getLogger(__name__)


class StuckPageError(RuntimeError):
    """A full page inside one millisecond: paging by time cannot get past it."""


def day_prefix(currency: str, day: date) -> str:
    return f"trades/{currency}/{day.isoformat()}"


def is_complete(day: date, now: datetime) -> bool:
    return now >= datetime.combine(day + timedelta(days=1), time.min, UTC) + SETTLE


async def backfill_day(
    client: DeribitClient,
    store: Store,
    currency: str,
    day: date,
    *,
    now: datetime | None = None,
    page_size: int = PAGE_SIZE,
) -> bool:
    """Land one finished day. Returns False if it was already there."""
    if not is_complete(day, now or datetime.now(UTC)):
        raise ValueError(f"{day} is not over yet")
    prefix = day_prefix(currency, day)
    marker = f"{prefix}/_SUCCESS.json"
    if store.exists(marker):
        return False

    start = datetime.combine(day, time.min, UTC)
    cursor = int(start.timestamp() * 1000)
    end = int((start + timedelta(days=1)).timestamp() * 1000) - 1
    pages: list[dict[str, str | int]] = []
    boundary: set[str] = set()  # ids already seen at the cursor's millisecond
    total = 0
    while True:
        response = await client.get(
            "get_last_trades_by_currency_and_time",
            {
                "currency": currency,
                "kind": "any",
                "start_timestamp": cursor,
                "end_timestamp": end,
                "count": page_size,
                "sorting": "asc",
            },
        )
        trades = response.result["trades"]
        name = f"page-{len(pages):05d}.json.gz"
        body = gzip.compress(response.raw, mtime=0)
        store.put(f"{prefix}/{name}", body)
        pages.append({"name": name, "sha256": hashlib.sha256(body).hexdigest()})
        total += sum(t["trade_id"] not in boundary for t in trades)

        if not response.result["has_more"]:
            break
        last = trades[-1]["timestamp"] if trades else cursor
        if last <= cursor:
            raise StuckPageError(f"{currency} {day}: cannot page past timestamp {cursor}")
        cursor = last
        boundary = {t["trade_id"] for t in trades if t["timestamp"] == last}

    store.put(marker, json.dumps({"trades": total, "pages": pages}).encode())
    log.info("%s %s: %d trades in %d pages", currency, day, total, len(pages))
    return True
