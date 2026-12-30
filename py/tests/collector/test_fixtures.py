"""The committed sample of real data: one day of ETH trades, three chain snapshots."""

import gzip
import hashlib
import json
from pathlib import Path

RAW = Path(__file__).parent.parent / "fixtures" / "raw"


def test_trade_day_is_whole_and_unbroken() -> None:
    (marker_path,) = RAW.glob("trades/ETH/*/_SUCCESS.json")
    marker = json.loads(marker_path.read_bytes())

    trades = {}
    for page in marker["pages"]:
        body = (marker_path.parent / page["name"]).read_bytes()
        assert hashlib.sha256(body).hexdigest() == page["sha256"]
        for trade in json.loads(gzip.decompress(body))["result"]["trades"]:
            trades[trade["trade_id"]] = trade
    assert len(trades) == marker["trades"]

    # Deribit numbers each instrument's trades, so a gap is a missed trade.
    sequences: dict[str, list[int]] = {}
    for trade in trades.values():
        sequences.setdefault(trade["instrument_name"], []).append(trade["trade_seq"])
    for name, seqs in sequences.items():
        assert max(seqs) - min(seqs) + 1 == len(set(seqs)), name


def test_three_snapshots_of_each_chain() -> None:
    for dataset in ("option_chain", "futures_chain"):
        for currency in ("BTC", "ETH"):
            files = list((RAW / dataset / currency).rglob("*.json.gz"))
            assert len(files) == 3
            for file in files:
                rows = json.loads(gzip.decompress(file.read_bytes()))["result"]
                assert rows
                if dataset == "option_chain":
                    assert all("underlying_price" in row for row in rows)
