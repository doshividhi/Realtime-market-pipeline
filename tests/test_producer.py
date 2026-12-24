import json
from datetime import UTC, datetime

import numpy as np
import pandas as pd
import pytest

from producer.chaos import ChaosStats, with_chaos
from producer.schema import Trade
from producer.sinks import FileSink
from producer.sources import candle_to_trades, parse_coinbase


def candle(**kw):
    row = dict(
        timestamp=1772433780,
        time=pd.Timestamp(1772433780, unit="s", tz="UTC"),
        open=100.0,
        high=105.5,
        low=98.25,
        close=101.0,
        volume=2.5,
    )
    row.update(kw)
    return pd.Series(row)


@pytest.mark.parametrize("volume", [0.0001, 0.4, 2.5, 80.0])
def test_trades_rebuild_the_exact_candle(volume):
    trades = candle_to_trades(candle(volume=volume), "BTC-USD", np.random.default_rng(0))
    prices = [t.price for t in trades]
    assert prices[0] == 100.0 and prices[-1] == 101.0
    assert max(prices) == 105.5 and min(prices) == 98.25
    assert sum(t.size for t in trades) == pytest.approx(volume, rel=1e-9)
    times = [t.event_time for t in trades]
    assert times == sorted(times) and all(t.event_time.second < 60 for t in trades)
    for t in trades:
        t.validate()


def test_empty_minute_has_no_trades():
    assert candle_to_trades(candle(volume=0.0), "BTC-USD", np.random.default_rng(0)) == []


def test_coinbase_message_uses_taker_side():
    msg = {
        "type": "match",
        "trade_id": 865,
        "product_id": "BTC-USD",
        "price": "94123.45",
        "size": "0.012",
        "side": "sell",
        "time": "2026-12-24T18:30:01.123456Z",
        "maker_order_id": "x",
        "taker_order_id": "y",
    }
    t = parse_coinbase(msg)
    assert t.side == "buy"  # maker sold, so the taker bought
    assert t.price == 94123.45 and t.event_time.tzinfo is not None
    assert parse_coinbase({"type": "subscriptions"}) is None


def test_trade_json_roundtrip_and_validation():
    now = datetime(2026, 3, 2, 10, 0, tzinfo=UTC)
    t = Trade("1", "BTC-USD", 10.0, 1.0, "buy", now, now, "replay")
    d = json.loads(t.to_json())
    assert d["event_time"] == "2026-03-02T10:00:00.000Z"
    with pytest.raises(ValueError):
        Trade("1", "BTC-USD", -1.0, 1.0, "buy", now, now, "replay").validate()


def test_chaos_duplicates_and_delays_are_injected_and_reproducible():
    rng = np.random.default_rng(1)
    rows = [
        candle(timestamp=1772433780 + 60 * i, time=pd.Timestamp(1772433780 + 60 * i, unit="s", tz="UTC"))
        for i in range(200)
    ]
    trades = [t for r in rows for t in candle_to_trades(r, "BTC-USD", rng)]
    stats = ChaosStats()
    out = list(with_chaos(trades, dup_rate=0.05, late_rate=0.05, stats=stats, seed=3))
    assert len(out) == len(trades) + stats.duplicated
    assert stats.duplicated > 0 and stats.delayed > 0
    ids = [t.trade_id for _, t in out]
    assert len(set(ids)) == len(trades)  # every trade still arrives, some twice
    releases = [r for r, _ in out]
    assert releases == sorted(releases)  # emitted in arrival order
    late = [t for r, t in out if r - t.event_time.timestamp() >= 20]
    assert len(late) >= stats.delayed  # delayed trades really arrive late
    again = list(with_chaos(trades, dup_rate=0.05, late_rate=0.05, seed=3))
    assert [t.trade_id for _, t in again] == ids


def test_file_sink_writes_complete_files_only(tmp_path):
    sink = FileSink(tmp_path, rows_per_file=3)
    now = datetime(2026, 3, 2, tzinfo=UTC)
    for i in range(7):
        sink.send(Trade(str(i), "BTC-USD", 1.0, 1.0, "buy", now, now, "replay"))
    assert len(list(tmp_path.glob("*.json"))) == 2  # 6 rows flushed, 1 still buffered
    sink.close()
    files = list(tmp_path.glob("*.json"))
    assert sum(len(f.read_text().splitlines()) for f in files) == 7
    assert not list(tmp_path.glob(".*.tmp"))
