import numpy as np
import pandas as pd

from streaming.alerts import detect


def bars(n=90, seed=0):
    rng = np.random.default_rng(seed)
    t = pd.date_range("2026-03-02", periods=n, freq="1min", tz="UTC")
    close = 70000 * np.exp(np.cumsum(rng.normal(0, 0.0005, n)))
    vol = np.exp(rng.normal(-1, 0.5, n))
    return pd.DataFrame({"symbol": "BTC-USD", "bucket": t, "close": close, "volume": vol, "trades": 20})


def touched(df, i):
    return {("BTC-USD", df["bucket"].iloc[i])}


def test_calm_market_raises_nothing():
    df = bars()
    assert detect(df, {("BTC-USD", b) for b in df["bucket"]}) == []


def test_price_jump_is_flagged():
    df = bars()
    df.loc[80:, "close"] *= 1.012  # a sudden 1.2% jump at minute 80
    alerts = detect(df, touched(df, 80))
    assert [a["kind"] for a in alerts] == ["price_move"]
    assert alerts[0]["severity"] == "critical" and alerts[0]["details"]["return_pct"] > 1


def test_volume_burst_is_flagged():
    df = bars()
    df.loc[85, "volume"] = df["volume"].iloc[25:85].mean() * 40
    alerts = detect(df, touched(df, 85))
    assert [a["kind"] for a in alerts] == ["volume_spike"]


def test_needs_history_before_alerting():
    df = bars(n=20)
    df.loc[15, "close"] *= 1.05
    assert detect(df, touched(df, 15)) == []
