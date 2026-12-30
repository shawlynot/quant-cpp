"""Option and futures chain snapshots.

Each lands as `{dataset}/{currency}/{date}/{HHMMSS}Z.json.gz`.
"""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections.abc import Sequence
from datetime import UTC, datetime

from shawlynot.quant.collector.storage import Store
from shawlynot.quant.deribit.client import DeribitClient

DATASETS = {"option_chain": "option", "futures_chain": "future"}

log = logging.getLogger(__name__)


async def snapshot(client: DeribitClient, store: Store, currencies: Sequence[str]) -> int:
    """Take one snapshot of everything. Returns how many fetches failed."""
    failures = 0
    for currency in currencies:
        for dataset, kind in DATASETS.items():
            try:
                taken = datetime.now(UTC)
                response = await client.get(
                    "get_book_summary_by_currency", {"currency": currency, "kind": kind}
                )
                key = f"{dataset}/{currency}/{taken:%Y-%m-%d}/{taken:%H%M%S}Z.json.gz"
                store.put(key, gzip.compress(response.raw, mtime=0))
                log.info("stored %s", key)
            except Exception:
                # One failure must not cost the other datasets, or the next tick.
                log.exception("snapshot %s %s failed", dataset, currency)
                failures += 1
    return failures


def seconds_to_next_tick(now: float, interval: float) -> float:
    """Ticks sit on multiples of `interval`, so restarts do not shift them."""
    return interval - now % interval


async def run(
    client: DeribitClient, store: Store, currencies: Sequence[str], interval: float
) -> None:
    loop = asyncio.get_running_loop()
    while True:
        await asyncio.sleep(seconds_to_next_tick(datetime.now(UTC).timestamp(), interval))
        started = loop.time()
        failures = await snapshot(client, store, currencies)
        log.info("snapshot done in %.1fs, %d failed", loop.time() - started, failures)
