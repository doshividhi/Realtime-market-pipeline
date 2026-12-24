"""Write Spark's micro-batches into Postgres / TimescaleDB, exactly once.

Spark guarantees each micro-batch is delivered *at least* once: after a crash it
re-runs the last batch. Every batch is written in one transaction together with a
row in sink_batches. If that row already exists, the batch was committed before and
is skipped, so a retry can't double-count volume.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg

from .alerts import LOOKBACK, detect

log = logging.getLogger(__name__)
SCHEMA_SQL = Path(__file__).resolve().parent.parent / "db" / "init.sql"

UPSERT_BAR = """
insert into bars_1m as b (symbol, bucket, open, high, low, close, volume, notional, trades,
                          buy_volume, first_event_time, last_event_time)
values (%(symbol)s, %(bucket)s, %(open)s, %(high)s, %(low)s, %(close)s, %(volume)s, %(notional)s,
        %(trades)s, %(buy_volume)s, %(first_event_time)s, %(last_event_time)s)
on conflict (symbol, bucket) do update set
    -- merge a partial bar into the stored one (every right-hand side sees the old row)
    open   = case when excluded.first_event_time < b.first_event_time then excluded.open else b.open end,
    close  = case when excluded.last_event_time >= b.last_event_time then excluded.close else b.close end,
    high   = greatest(b.high, excluded.high),
    low    = least(b.low, excluded.low),
    volume = b.volume + excluded.volume,
    notional   = b.notional + excluded.notional,
    trades     = b.trades + excluded.trades,
    buy_volume = b.buy_volume + excluded.buy_volume,
    first_event_time = least(b.first_event_time, excluded.first_event_time),
    last_event_time  = greatest(b.last_event_time, excluded.last_event_time),
    updated_at = now()
"""

UPSERT_ALERT = """
insert into alerts (symbol, bucket, kind, severity, value, threshold, details)
values (%(symbol)s, %(bucket)s, %(kind)s, %(severity)s, %(value)s, %(threshold)s, %(details)s)
on conflict (symbol, bucket, kind) do update set
    severity = excluded.severity, value = excluded.value, details = excluded.details
"""


class PostgresSink:
    def __init__(self, dsn: str):
        self.dsn = dsn

    def ensure_schema(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as con:
            con.execute(SCHEMA_SQL.read_text())

    def write_bars(self, query_id: str, batch_id: int, bars: list[dict], trades: int) -> dict:
        """Merge one batch of partial bars, raise alerts, and record the batch. Returns stats."""
        now = datetime.now(UTC)
        with psycopg.connect(self.dsn) as con, con.transaction():
            if con.execute(
                "select 1 from sink_batches where query_id = %s and batch_id = %s", (query_id, batch_id)
            ).fetchone():
                log.info("batch %s already committed, skipping retry", batch_id)
                return {"skipped": True}
            alerts: list[dict] = []
            if bars:
                with con.cursor() as cur:
                    cur.executemany(UPSERT_BAR, bars)
                alerts = self._alerts(con, bars)
                if alerts:
                    with con.cursor() as cur:
                        cur.executemany(UPSERT_ALERT, [{**a, "details": json.dumps(a["details"])} for a in alerts])
            max_event = max((b["last_event_time"] for b in bars), default=None)
            max_ingest = max((b["last_ingest_time"] for b in bars if b.get("last_ingest_time")), default=None)
            lag_ms = (now - max_ingest).total_seconds() * 1000 if max_ingest else None
            con.execute(
                """insert into sink_batches (query_id, batch_id, trades, bars_touched, alerts_raised,
                                             max_event_time, ingest_lag_ms)
                   values (%s, %s, %s, %s, %s, %s, %s)""",
                (query_id, batch_id, trades, len(bars), len(alerts), max_event, lag_ms),
            )
        return {"skipped": False, "bars": len(bars), "alerts": len(alerts), "ingest_lag_ms": lag_ms}

    def _alerts(self, con, bars: list[dict]) -> list[dict]:
        touched = {(b["symbol"], pd.Timestamp(b["bucket"])) for b in bars}
        first = min(b["bucket"] for b in bars) - timedelta(minutes=LOOKBACK + 1)
        last = max(b["bucket"] for b in bars)
        rows = con.execute(
            """select symbol, bucket, close, volume, trades from bars_1m
               where symbol = any(%s) and bucket between %s and %s""",
            (sorted({s for s, _ in touched}), first, last),
        ).fetchall()
        history = pd.DataFrame(rows, columns=["symbol", "bucket", "close", "volume", "trades"])
        history["bucket"] = pd.to_datetime(history["bucket"], utc=True)
        touched = {(s, b.tz_convert("UTC") if b.tzinfo else b.tz_localize("UTC")) for s, b in touched}
        return detect(history, touched)

    def write_dead_letters(self, query_id: str, batch_id: int, rows: list[dict]) -> None:
        with psycopg.connect(self.dsn) as con, con.transaction():
            if con.execute(
                "select 1 from sink_batches where query_id = %s and batch_id = %s", (query_id, batch_id)
            ).fetchone():
                return
            with con.cursor() as cur:
                cur.executemany(
                    "insert into dead_letters (batch_id, reason, raw) values (%s, %s, %s)",
                    [(batch_id, r["reason"], (r["raw"] or "")[:2000]) for r in rows],
                )
            con.execute(
                """insert into sink_batches (query_id, batch_id, trades, bars_touched, alerts_raised)
                   values (%s, %s, %s, 0, 0)""",
                (query_id, batch_id, len(rows)),
            )

    def write_progress(self, p: dict) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as con:
            con.execute(
                """insert into stream_progress values (%(query_name)s, %(batch_id)s, %(reported_at)s,
                       %(input_rows)s, %(input_rows_per_sec)s, %(processed_rows_per_sec)s,
                       %(batch_duration_ms)s, %(watermark)s, %(dropped_late_rows)s, %(state_rows)s)
                   on conflict (query_name, batch_id) do nothing""",
                p,
            )
