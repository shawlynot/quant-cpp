"""Throwaway week-1 script: save Deribit trades as raw, gzipped JSON pages.

Writes one file per API page, untouched, under
`<out>/trades/<currency>/<YYYY-MM-DD>/page-NNNNN.json.gz`, so later stages can
be built and re-run offline. The week-2 collector replaces this.

    uv run deribit-trades-dump --currency BTC --days 7 --out data/raw
    uv run deribit-trades-dump --currency BTC --start 2026-11-08T00:00 --hours 1 \
        --out tests/fixtures/raw
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from shawlynot.quant.deribit.client import DeribitClient

HISTORY_BASE_URL = "https://history.deribit.com/api/v2"
REQUESTS_PER_SECOND = 5.0


def _ms(t: datetime) -> int:
    return int(t.timestamp() * 1000)


async def dump_day(
    client: DeribitClient,
    currency: str,
    start: datetime,
    end: datetime,
    out: Path,
) -> int:
    """Page through [start, end) and write each page. Returns trades seen."""
    day_dir = out / "trades" / currency / f"{start:%Y-%m-%d}"
    day_dir.mkdir(parents=True, exist_ok=True)

    cursor, end_ms = _ms(start), _ms(end) - 1
    seen: set[str] = set()
    page = 0
    while True:
        result: dict[str, Any] = await client.get_last_trades_by_currency_and_time(
            currency, cursor, end_ms
        )
        trades: list[dict[str, Any]] = result.get("trades", [])
        (day_dir / f"page-{page:05d}.json.gz").write_bytes(
            gzip.compress(json.dumps(result).encode(), mtime=0)
        )
        page += 1
        seen.update(t["trade_id"] for t in trades)
        if not result.get("has_more") or not trades:
            break
        # Resume from the last timestamp; trades sharing it are deduped by
        # id downstream. A page entirely within one millisecond would never
        # advance, so step past it rather than loop forever.
        last_ts = int(trades[-1]["timestamp"])
        cursor = last_ts if last_ts > cursor else cursor + 1
        await asyncio.sleep(1.0 / REQUESTS_PER_SECOND)
    return len(seen)


async def run(currency: str, start: datetime, end: datetime, out: Path) -> None:
    async with DeribitClient(HISTORY_BASE_URL, timeout=30.0) as client:
        day = start
        while day < end:
            day_end = min(
                datetime.combine(day.date() + timedelta(days=1), datetime.min.time(), UTC), end
            )
            n = await dump_day(client, currency, day, day_end, out)
            print(f"{currency} {day:%Y-%m-%d %H:%M}..{day_end:%H:%M}: {n} trades")
            day = day_end


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--currency", default="BTC")
    p.add_argument("--out", type=Path, default=Path("data/raw"))
    p.add_argument("--start", help="UTC start, ISO format; default: --days ago at 00:00")
    span = p.add_mutually_exclusive_group()
    span.add_argument("--days", type=int, default=7)
    span.add_argument("--hours", type=int)
    args = p.parse_args()

    if args.start:
        start = datetime.fromisoformat(args.start).replace(tzinfo=UTC)
    else:
        today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        start = today - timedelta(days=args.days)
    end = start + (timedelta(hours=args.hours) if args.hours else timedelta(days=args.days))
    asyncio.run(run(args.currency, start, end, args.out))


if __name__ == "__main__":
    main()
