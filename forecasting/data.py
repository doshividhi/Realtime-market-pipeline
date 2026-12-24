"""Hourly features and targets for next-hour volatility, built from real 1-minute BTC bars.

Why volatility and not price? The direction of the next hour's price is close to a
coin flip (we test that too, see evaluate.py). How *much* the price will move is
genuinely forecastable: calm hours follow calm hours, wild hours follow wild hours,
and activity follows the daily clock. Risk limits, options pricing and position
sizing all run on volatility forecasts.

Realized volatility (RV) of an hour = sqrt(sum of squared 1-minute log returns).
Everything at hour t uses only data up to the end of hour t; the target is hour t+1.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

TRAIN_END = "2026-01-01"  # train on 2025
VALID_END = "2026-03-01"  # tune on Jan-Feb 2026
# test on Mar 2026 onwards: data the models never saw


def hourly(minutes: pd.DataFrame) -> pd.DataFrame:
    """minutes: time (UTC), close, volume -> one row per hour."""
    m = minutes.set_index("time").sort_index()
    r = np.log(m["close"]).diff()
    hours = pd.DataFrame(
        {
            "rv": np.sqrt((r**2).resample("1h").sum(min_count=30)),
            "volume": m["volume"].resample("1h").sum(),
            "minutes": r.resample("1h").count(),
        }
    )
    # the return from the previous hour's close to this hour's close
    hours["ret"] = np.log(m["close"].resample("1h").last()).diff()
    # A BTC hour with zero price movement is a data gap filled with the last price, not a real hour.
    hours = hours[(hours["minutes"] >= 50) & (hours["rv"] > 0)]
    return hours.dropna()


def features(h: pd.DataFrame) -> pd.DataFrame:
    """HAR-style features (1 hour, 4 hours, 1 day, 1 week) plus clock and flow."""
    f = pd.DataFrame(index=h.index)
    var = h["rv"] ** 2
    f["lrv_1h"] = np.log(h["rv"])
    for name, n in [("lrv_4h", 4), ("lrv_24h", 24), ("lrv_168h", 168)]:
        f[name] = 0.5 * np.log(var.rolling(n).mean())
    f["ret_1h"] = h["ret"]
    f["neg_ret_1h"] = h["ret"].clip(upper=0)  # drops tend to raise volatility more than rises
    f["lvol_1h"] = np.log1p(h["volume"])
    f["lvol_24h"] = np.log1p(h["volume"].rolling(24).mean())
    nxt = h.index + pd.Timedelta(hours=1)  # the clock of the hour being forecast
    for k in (1, 2):
        f[f"hour_sin{k}"] = np.sin(2 * np.pi * k * nxt.hour / 24)
        f[f"hour_cos{k}"] = np.cos(2 * np.pi * k * nxt.hour / 24)
    f["weekend"] = (nxt.dayofweek >= 5).astype(float)
    f["target"] = np.log(h["rv"]).shift(-1)  # log RV of the next hour
    f["target_ret"] = h["ret"].shift(-1)  # next hour's return, for the direction test
    # The next hour must really be the next hour (no gap in the data).
    f["next_ok"] = (h.index.to_series().shift(-1) - h.index.to_series()) == pd.Timedelta(hours=1)
    return f[f["next_ok"]].drop(columns="next_ok").dropna()


def split(f: pd.DataFrame):
    train = f[f.index < TRAIN_END]
    valid = f[(f.index >= TRAIN_END) & (f.index < VALID_END)]
    test = f[f.index >= VALID_END]
    return train, valid, test
