"""`collector` command line.

    collector trades --days 90
    collector snapshot            # every 5 minutes until stopped
    collector snapshot --once

Snapshots authenticate with CLIENT_ID and CLIENT_SECRET. The backfill does not:
history.deribit.com has no login endpoint. Output goes to the directory given by
--out, or to S3 (S3_ENDPOINT_URL, COLLECTOR_S3_ACCESS_KEY,
COLLECTOR_S3_SECRET_KEY, optional RAW_BUCKET).
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from shawlynot.quant.collector import snapshots, trades
from shawlynot.quant.collector.storage import DirectoryStore, S3Store, Store
from shawlynot.quant.deribit.client import (
    DEFAULT_BASE_URL,
    HISTORY_BASE_URL,
    Credentials,
    DeribitClient,
)


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"collector: {name} is not set")
    return value


def _parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--currency", action="append", help="repeatable; default: BTC and ETH")
    common.add_argument("--out", type=Path, help="write to this directory instead of S3")

    parser = argparse.ArgumentParser(prog="collector")
    commands = parser.add_subparsers(dest="command", required=True)

    backfill = commands.add_parser("trades", parents=[common], help="backfill finished days")
    backfill.add_argument("--days", type=int, default=90, help="days to load, ending at --end")
    backfill.add_argument("--end", type=date.fromisoformat, help="last day; default: yesterday")

    snap = commands.add_parser("snapshot", parents=[common], help="snapshot the chains")
    snap.add_argument("--once", action="store_true")
    snap.add_argument("--interval", type=float, default=300.0, help="seconds")
    return parser


async def _run(args: argparse.Namespace) -> int:
    store: Store = (
        DirectoryStore(args.out)
        if args.out
        else S3Store(
            _env("S3_ENDPOINT_URL"),
            _env("COLLECTOR_S3_ACCESS_KEY"),
            _env("COLLECTOR_S3_SECRET_KEY"),
            os.environ.get("RAW_BUCKET", "raw"),
        )
    )
    currencies = args.currency or ["BTC", "ETH"]

    if args.command == "trades":
        end = args.end or datetime.now(UTC).date() - timedelta(days=1)
        async with DeribitClient(HISTORY_BASE_URL) as client:
            # Newest first, so recent data is there early in a long run.
            for offset in range(args.days):
                for currency in currencies:
                    await trades.backfill_day(client, store, currency, end - timedelta(days=offset))
        return 0

    credentials = Credentials(_env("CLIENT_ID"), _env("CLIENT_SECRET"))
    async with DeribitClient(DEFAULT_BASE_URL, credentials=credentials) as client:
        if args.once:
            return 1 if await snapshots.snapshot(client, store, currencies) else 0
        await snapshots.run(client, store, currencies, args.interval)
    return 0


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # One line per request is too much over a backfill.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    sys.exit(asyncio.run(_run(_parser().parse_args())))
