"""The one message format every part of the pipeline agrees on: a single trade."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

SIDES = {"buy", "sell"}


@dataclass(frozen=True)
class Trade:
    trade_id: str  # unique per symbol, used to drop duplicates downstream
    symbol: str  # e.g. "BTC-USD"
    price: float
    size: float  # amount of the coin traded
    side: str  # "buy" or "sell" (the taker's side)
    event_time: datetime  # when the exchange says the trade happened (UTC)
    ingest_time: datetime  # when our producer received it (UTC)
    source: str  # "coinbase" or "replay"

    def validate(self) -> None:
        if not self.trade_id or not self.symbol:
            raise ValueError("trade_id and symbol are required")
        if not (self.price > 0 and self.size > 0):
            raise ValueError(f"price and size must be positive: {self.price}, {self.size}")
        if self.side not in SIDES:
            raise ValueError(f"side must be buy or sell, got {self.side!r}")
        if self.event_time.tzinfo is None or self.ingest_time.tzinfo is None:
            raise ValueError("timestamps must be timezone-aware UTC")

    def to_json(self) -> bytes:
        d = asdict(self)
        d["event_time"] = iso(self.event_time)
        d["ingest_time"] = iso(self.ingest_time)
        return json.dumps(d, separators=(",", ":")).encode()


def iso(ts: datetime) -> str:
    """ISO-8601 in UTC with millisecond precision, e.g. 2026-03-01T14:05:09.123Z"""
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utcnow() -> datetime:
    return datetime.now(UTC)
