"""Where trades come from.

CoinbaseSource  live trades from Coinbase's public WebSocket feed (no API key needed).
ReplaySource    real BTC/USD history (Bitstamp 1-minute candles) turned back into trades,
                so the pipeline can be run, tested and load-tested without a live market.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd

from .schema import Trade, utcnow

log = logging.getLogger(__name__)

COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"


# ---------------------------------------------------------------- live feed
def parse_coinbase(msg: dict, received_at: datetime | None = None) -> Trade | None:
    """Turn one Coinbase 'match' message into a Trade. Other message types return None.

    Coinbase reports the *maker's* side; the taker (who caused the trade) is the
    opposite side, which is what matters for buy/sell pressure.
    """
    if msg.get("type") not in ("match", "last_match"):
        return None
    taker_side = "sell" if msg["side"] == "buy" else "buy"
    trade = Trade(
        trade_id=str(msg["trade_id"]),
        symbol=msg["product_id"],
        price=float(msg["price"]),
        size=float(msg["size"]),
        side=taker_side,
        event_time=datetime.fromisoformat(msg["time"]).astimezone(UTC),
        ingest_time=received_at or utcnow(),
        source="coinbase",
    )
    trade.validate()
    return trade


class CoinbaseSource:
    def __init__(self, symbols: list[str]):
        self.symbols = symbols

    async def stream(self) -> AsyncIterator[Trade]:
        """Yield live trades forever, reconnecting with backoff if the connection drops."""
        import websockets

        backoff = 1
        while True:
            try:
                async with websockets.connect(COINBASE_WS, ping_interval=20, max_size=2**22) as ws:
                    await ws.send(
                        json.dumps({"type": "subscribe", "product_ids": self.symbols, "channels": ["matches"]})
                    )
                    log.info("connected to Coinbase, subscribed to %s", self.symbols)
                    backoff = 1
                    async for raw in ws:
                        msg = json.loads(raw)
                        if msg.get("type") == "error":
                            raise RuntimeError(f"Coinbase error: {msg}")
                        trade = parse_coinbase(msg)
                        if trade:
                            yield trade
            except (OSError, RuntimeError, websockets.ConnectionClosed) as exc:
                log.warning("feed dropped (%s), reconnecting in %ss", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)


# ---------------------------------------------------------------- replay of real history
def load_history(path, start: str | None = None, end: str | None = None) -> pd.DataFrame:
    """Read Bitstamp 1-minute candles (timestamp, open, high, low, close, volume)."""
    df = pd.read_csv(path)
    df["time"] = pd.to_datetime(df["timestamp"], unit="s", utc=True)
    df["volume"] = df["volume"].fillna(0.0)
    if start:
        df = df[df["time"] >= pd.Timestamp(start, tz="UTC")]
    if end:
        df = df[df["time"] < pd.Timestamp(end, tz="UTC")]
    return df.sort_values("time").reset_index(drop=True)


def candle_to_trades(row, symbol: str, rng: np.random.Generator) -> list[Trade]:
    """Rebuild plausible individual trades from one real 1-minute candle.

    The trades start at the open, touch the high and the low, end at the close,
    and their sizes add up to the candle's real volume. So the pipeline's own
    1-minute bars should reproduce the original candle exactly (a test checks this).
    """
    if row.volume <= 0:
        return []
    n = int(np.clip(round(3 + 6 * np.log1p(row.volume * 10)), 4, 40))
    prices = np.round(rng.uniform(row.low, row.high, n), 2)  # whole cents, like a real exchange
    prices[0], prices[-1] = row.open, row.close
    # the high and the low each happen once, somewhere in the middle
    hi, lo = rng.choice(np.arange(1, n - 1), size=2, replace=False)
    prices[hi], prices[lo] = row.high, row.low
    sizes = rng.dirichlet(np.ones(n)) * row.volume
    seconds = np.sort(rng.uniform(0, 59.999, n))
    seconds[0] = min(seconds[0], 0.5)
    ingest = utcnow()
    trades, prev = [], row.open
    start = row.time.to_pydatetime()
    for i in range(n):
        side = "buy" if prices[i] >= prev else "sell"  # tick rule: an uptick is buyer-initiated
        prev = prices[i]
        trades.append(
            Trade(
                trade_id=f"bs-{int(row.timestamp)}-{i}",
                symbol=symbol,
                price=float(prices[i]),
                size=float(max(sizes[i], 1e-8)),
                side=side,
                event_time=start + timedelta(seconds=float(seconds[i])),
                ingest_time=ingest,
                source="replay",
            )
        )
    return trades


class ReplaySource:
    def __init__(self, history: pd.DataFrame, symbol: str = "BTC-USD", seed: int = 7):
        self.history = history
        self.symbol = symbol
        self.rng = np.random.default_rng(seed)

    def trades(self) -> Iterator[Trade]:
        for row in self.history.itertuples(index=False):
            yield from candle_to_trades(row, self.symbol, self.rng)
