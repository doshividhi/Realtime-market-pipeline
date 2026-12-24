"""Publish trades into the pipeline.

# live market (Coinbase), into Kafka
python -m producer.main --source coinbase --sink kafka

# replay real history in real time, rebased so it looks live, with network chaos
python -m producer.main --source replay --start 2026-03-01 --speed 1 --rebase --dup-rate 0.01 --late-rate 0.02

# replay as fast as possible (load test)
python -m producer.main --source replay --start 2026-03-01 --end 2026-03-08 --speed 0
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import time
from dataclasses import replace
from datetime import timedelta

from .chaos import ChaosStats, with_chaos
from .schema import utcnow
from .sinks import FileSink, KafkaSink, StdoutSink
from .sources import CoinbaseSource, ReplaySource, load_history

log = logging.getLogger("producer")
DEFAULT_HISTORY = os.getenv("HISTORY_PATH", "data/history/btcusd_bitstamp_1min_latest.csv")


def make_sink(args):
    if args.sink == "kafka":
        return KafkaSink(args.bootstrap, args.topic)
    if args.sink == "files":
        return FileSink(args.out_dir, rows_per_file=args.rows_per_file)
    return StdoutSink()


def run_replay(args, sink) -> None:
    history = load_history(args.history, args.start, args.end)
    if history.empty:
        raise SystemExit("No history in that date range. Run scripts/get_history.py first.")
    stats = ChaosStats()
    stream = with_chaos(ReplaySource(history).trades(), dup_rate=args.dup_rate, late_rate=args.late_rate, stats=stats)
    first_event = history["time"].iloc[0].timestamp()
    wall_start = time.monotonic()
    shift = (utcnow() - history["time"].iloc[0].to_pydatetime()) if args.rebase else timedelta(0)
    sent, last_report = 0, time.monotonic()
    for release, trade in stream:
        if args.speed > 0:  # wait until this trade "arrives"
            due = wall_start + (release - first_event) / args.speed
            pause = due - time.monotonic()
            if pause > 0:
                time.sleep(pause)
        if args.rebase:  # make history look like it's happening now
            trade = replace(trade, event_time=trade.event_time + shift, ingest_time=utcnow())
        sink.send(trade)
        sent += 1
        if time.monotonic() - last_report > 10:
            rate = sent / (time.monotonic() - wall_start)
            log.info("sent %s trades (%.0f/s), %s duplicated, %s delayed", sent, rate, stats.duplicated, stats.delayed)
            last_report = time.monotonic()
        if args.max_trades and sent >= args.max_trades:
            break
    log.info("done: %s trades, %s duplicates and %s late trades injected", sent, stats.duplicated, stats.delayed)


async def run_live(args, sink) -> None:
    sent, start = 0, time.monotonic()
    async for trade in CoinbaseSource(args.symbols).stream():
        sink.send(trade)
        sent += 1
        if sent % 500 == 0:
            log.info("sent %s live trades (%.1f/s)", sent, sent / (time.monotonic() - start))
        if args.max_trades and sent >= args.max_trades:
            break


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", choices=["coinbase", "replay"], default="replay")
    p.add_argument("--symbols", nargs="+", default=["BTC-USD", "ETH-USD", "SOL-USD"], help="live feed only")
    p.add_argument("--history", default=DEFAULT_HISTORY)
    p.add_argument("--start", help="replay from this date, e.g. 2026-03-01")
    p.add_argument("--end", help="replay up to (not including) this date")
    p.add_argument("--speed", type=float, default=1.0, help="1 = real time, 60 = an hour per minute, 0 = max")
    p.add_argument("--rebase", action="store_true", help="shift replayed times so they look live")
    p.add_argument("--dup-rate", type=float, default=0.0, help="share of trades sent twice")
    p.add_argument("--late-rate", type=float, default=0.0, help="share of trades delivered 20-240 s late")
    p.add_argument("--sink", choices=["kafka", "files", "stdout"], default="kafka")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "trades"))
    p.add_argument("--out-dir", default="data/incoming")
    p.add_argument("--rows-per-file", type=int, default=2000, help="files sink only")
    p.add_argument("--max-trades", type=int, default=0)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    sink = make_sink(args)
    try:
        if args.source == "coinbase":
            asyncio.run(run_live(args, sink))
        else:
            run_replay(args, sink)
    except KeyboardInterrupt:
        pass
    finally:
        sink.close()
        log.info("delivered=%s failed=%s", sink.delivered, sink.failed)


if __name__ == "__main__":
    main()
