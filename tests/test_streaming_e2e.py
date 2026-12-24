"""End-to-end: real Spark + real Postgres, three micro-batches with known content.

Needs Java and a Postgres database: set TEST_PG_DSN (CI provides both).
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest

from streaming.sink import PostgresSink

DSN = os.getenv("TEST_PG_DSN")
ROOT = Path(__file__).resolve().parent.parent
pytestmark = pytest.mark.skipif(not DSN or not shutil.which("java"), reason="needs TEST_PG_DSN and Java")
T0 = datetime(2026, 3, 2, 10, 0, tzinfo=UTC)


def trade(tid, minute, second, price, size=1.0, side="buy"):
    t = T0 + timedelta(minutes=minute, seconds=second)
    stamp = t.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return json.dumps(
        {
            "trade_id": tid,
            "symbol": "BTC-USD",
            "price": price,
            "size": size,
            "side": side,
            "event_time": stamp,
            "ingest_time": stamp,
            "source": "test",
        }
    )


def write_batch(folder: Path, name: str, lines: list[str], mtime: float) -> None:
    path = folder / name
    path.write_text("\n".join(lines) + "\n")
    os.utime(path, (mtime, mtime))  # Spark reads files oldest first: one file per batch


def run_job(tmp: Path) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "streaming.job",
            "--source",
            "files",
            "--input-dir",
            str(tmp / "in"),
            "--available-now",
            "--max-files-per-trigger",
            "1",
            "--pg-dsn",
            DSN,
            "--checkpoint-dir",
            str(tmp / "ck"),
            "--lake-dir",
            str(tmp / "lake"),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("stream")
    with psycopg.connect(DSN, autocommit=True) as con:
        con.execute("drop table if exists bars_1m, alerts, sink_batches, dead_letters, stream_progress")
    (tmp / "in").mkdir()
    now = time.time() - 100
    # Batch 0: minutes 0-9, two trades a minute (price = 100 + minute, then +0.5), plus a resent trade.
    b0 = [trade(f"a{m}-{k}", m, 10 + 30 * k, 100 + m + 0.5 * k) for m in range(10) for k in range(2)]
    b0.append(trade("a5-0", 5, 10, 105))  # duplicate
    write_batch(tmp / "in", "b0.json", b0, now)
    # Batch 1: minutes 10-19.
    b1 = [trade(f"b{m}-{k}", m, 10 + 30 * k, 100 + m + 0.5 * k) for m in range(10, 20) for k in range(2)]
    write_batch(tmp / "in", "b1.json", b1, now + 10)
    # Batch 2: a late trade within the watermark, one far too late, a resend, and garbage.
    b2 = [
        trade("late-ok", 12, 55, 150.0, size=3.0),  # 7 min behind the stream: still counted
        trade("too-late", 5, 50, 999.0, size=9.0),  # 14 min behind: dropped by the watermark
        trade("b13-1", 13, 40, 113.5),  # duplicate from batch 1
        "this is not json",
    ]
    write_batch(tmp / "in", "b2.json", b2, now + 20)
    run_job(tmp)
    yield tmp


def q(sql, *args):
    with psycopg.connect(DSN) as con:
        return con.execute(sql, args).fetchall()


def test_bars_are_correct_and_duplicates_ignored(db):
    rows = q("select bucket, open, high, low, close, volume, trades from bars_1m order by bucket")
    assert len(rows) == 20
    assert sum(r[6] for r in rows) == 41  # 40 trades + the late one
    m5 = rows[5]
    assert (m5[1], m5[4], m5[6], m5[5]) == (105.0, 105.5, 2, 2.0)  # resent trade not counted twice


def test_late_trade_within_watermark_updates_its_bar(db):
    ((o, h, low, c, vol, n),) = q(
        "select open, high, low, close, volume, trades from bars_1m where bucket = '2026-03-02 10:12:00+00'"
    )
    assert n == 3 and vol == 5.0
    assert h == 150.0 and c == 150.0  # the late trade is the minute's last trade
    assert o == 112.0  # the open is still the first trade


def test_too_late_trade_is_dropped_and_counted(db):
    assert q("select max(high) from bars_1m where bucket = '2026-03-02 10:05:00+00'")[0][0] == 105.5
    assert q("select sum(dropped_late_rows) from stream_progress where query_name = 'trades'")[0][0] == 1


def test_bad_message_goes_to_dead_letters(db):
    assert q("select reason, raw from dead_letters") == [("not a trade message", "this is not json")]


def test_retried_batch_is_not_applied_twice(db):
    before = q("select volume, trades from bars_1m where bucket = '2026-03-02 10:00:00+00'")
    bar = {
        "symbol": "BTC-USD",
        "bucket": T0,
        "open": 1.0,
        "high": 1.0,
        "low": 1.0,
        "close": 1.0,
        "volume": 50.0,
        "notional": 50.0,
        "trades": 5,
        "buy_volume": 50.0,
        "first_event_time": T0,
        "last_event_time": T0,
        "last_ingest_time": T0,
    }
    assert PostgresSink(DSN).write_bars("trades", 0, [bar], 5) == {"skipped": True}
    assert q("select volume, trades from bars_1m where bucket = '2026-03-02 10:00:00+00'") == before


def test_restart_from_checkpoint_reprocesses_nothing(db):
    before = q("select sum(volume), sum(trades) from bars_1m")
    run_job(db)
    assert q("select sum(volume), sum(trades) from bars_1m") == before


def test_trades_are_archived_to_parquet(db):
    import pandas as pd

    archived = pd.read_parquet(db / "lake" / "trades")
    assert len(archived) == 41 and archived["trade_id"].is_unique
