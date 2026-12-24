"""Make a clean trade stream behave like a real network.

Real feeds resend messages after reconnects (duplicates) and deliver some messages
late and out of order. This wrapper injects both on purpose, so we can prove the
streaming job handles them: duplicates are dropped, late trades still update their
minute bar (up to the watermark), and anything later than that is counted, not lost silently.
"""

from __future__ import annotations

import heapq
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace
from datetime import timedelta

import numpy as np

from .schema import Trade


@dataclass
class ChaosStats:
    passed: int = 0
    duplicated: int = 0
    delayed: int = 0
    delays_s: list[float] = field(default_factory=list)


def with_chaos(
    trades: Iterable[Trade],
    dup_rate: float = 0.0,
    late_rate: float = 0.0,
    late_seconds: tuple[float, float] = (20, 240),
    seed: int = 11,
    stats: ChaosStats | None = None,
) -> Iterator[tuple[float, Trade]]:
    """Yield (release_time, trade) pairs in the order they would arrive.

    release_time is in event-time seconds: normally the trade's own time, later for a
    delayed trade, and a few seconds later for the copy of a duplicated one.
    """
    rng = np.random.default_rng(seed)
    stats = stats or ChaosStats()
    pending: list[tuple[float, int, Trade]] = []
    seq = 0
    for trade in trades:
        now = trade.event_time.timestamp()
        while pending and pending[0][0] <= now:
            release, _, t = heapq.heappop(pending)
            yield release, t
        if rng.random() < late_rate:
            delay = float(rng.uniform(*late_seconds))
            stats.delayed += 1
            stats.delays_s.append(delay)
            heapq.heappush(pending, (now + delay, seq, trade))
        else:
            stats.passed += 1
            yield now, trade
        if rng.random() < dup_rate:
            stats.duplicated += 1
            copy = replace(trade, ingest_time=trade.ingest_time + timedelta(seconds=1))
            heapq.heappush(pending, (now + float(rng.uniform(0.5, 5)), seq + 1, copy))
        seq += 2
    while pending:
        release, _, t = heapq.heappop(pending)
        yield release, t
