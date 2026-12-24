"""Market surveillance rules, applied to each minute bar that just changed.

price_move    the 1-minute return is far outside the last hour's normal range:
              |return| >= 5 standard deviations of the previous 60 returns, and >= 0.4%
volume_spike  the minute's volume is unusually high for the last hour: log-volume
              z-score >= 3.5, and at least 5x the hour's average volume

Volume is compared on a log scale because minute volumes are extremely skewed: a
plain "8x the median" rule fired 144 times a day on real 2025-26 BTC data.
Calibrated on 18 months of real Bitstamp minutes, these rules fire about once a day
each (price ~0.7/day, volume ~1.1/day). Critical: z >= 8 for price, z >= 5 for volume.

A bar needs 30 minutes of history before it can raise an alert.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

LOOKBACK = 60
MIN_HISTORY = 30
PRICE_Z, PRICE_Z_CRITICAL, PRICE_MIN_MOVE = 5.0, 8.0, 0.004
VOLUME_Z, VOLUME_Z_CRITICAL, VOLUME_MIN_MULTIPLE = 3.5, 5.0, 5.0


def detect(bars: pd.DataFrame, touched: set[tuple[str, pd.Timestamp]]) -> list[dict]:
    """bars: symbol, bucket, close, volume, trades for the touched bars and the hour before them."""
    alerts: list[dict] = []
    for symbol, g in bars.sort_values("bucket").groupby("symbol"):
        g = g.reset_index(drop=True)
        ret = np.log(g["close"] / g["close"].shift(1))
        log_vol = np.log(g["volume"].clip(lower=1e-12))
        for i, row in g.iterrows():
            if (symbol, row["bucket"]) not in touched or i < MIN_HISTORY:
                continue
            past = slice(max(0, i - LOOKBACK), i)

            sd, r = ret.iloc[past].std(), ret.iloc[i]
            if sd > 0 and np.isfinite(r):
                z = abs(r) / sd
                if z >= PRICE_Z and abs(r) >= PRICE_MIN_MOVE:
                    alerts.append(
                        _alert(
                            symbol,
                            row,
                            "price_move",
                            z,
                            PRICE_Z,
                            z >= PRICE_Z_CRITICAL,
                            {"return_pct": round(float(r) * 100, 3), "normal_sd_pct": round(float(sd) * 100, 4)},
                        )
                    )

            lv_sd = log_vol.iloc[past].std()
            avg_vol = g["volume"].iloc[past].mean()
            if lv_sd > 0 and avg_vol > 0:
                vz = (log_vol.iloc[i] - log_vol.iloc[past].mean()) / lv_sd
                multiple = row["volume"] / avg_vol
                if vz >= VOLUME_Z and multiple >= VOLUME_MIN_MULTIPLE:
                    alerts.append(
                        _alert(
                            symbol,
                            row,
                            "volume_spike",
                            vz,
                            VOLUME_Z,
                            vz >= VOLUME_Z_CRITICAL,
                            {"volume": round(float(row["volume"]), 6), "times_hourly_avg": round(float(multiple), 1)},
                        )
                    )
    return alerts


def _alert(symbol, row, kind, value, threshold, critical, details) -> dict:
    return {
        "symbol": symbol,
        "bucket": row["bucket"],
        "kind": kind,
        "severity": "critical" if critical else "warning",
        "value": round(float(value), 3),
        "threshold": threshold,
        "details": details,
    }
