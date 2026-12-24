"""Spark Structured Streaming job: trades in, minute bars + alerts + trade archive out.

    # the real pipeline: read from Kafka
    python -m streaming.job --source kafka

    # local/tests: read JSON-lines files, process everything there, then stop
    python -m streaming.job --source files --input-dir data/incoming --available-now

Two streaming queries share the same input:
  trades        good trades -> watermark + dedupe -> per batch: Parquet archive,
                minute bars merged into Postgres, alerts (exactly once)
  dead_letters  malformed messages -> dead_letters table
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from .sink import PostgresSink
from .transforms import dedupe, invalid_messages, minute_bars, parse, valid_trades

log = logging.getLogger("streaming")
ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"


def build_spark(source: str, app: str = "market-pipeline") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    if source == "kafka":
        import pyspark

        # Spark's Kafka connector must match the Spark version exactly.
        builder = builder.config(
            "spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
        )
    return builder.getOrCreate()


def read_source(spark: SparkSession, args) -> DataFrame:
    if args.source == "kafka":
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_per_trigger)
            .option("failOnDataLoss", "false")
            .load()
            .selectExpr("CAST(value AS STRING) AS value")
        )
    return spark.readStream.format("text").option("maxFilesPerTrigger", args.max_files_per_trigger).load(args.input_dir)


def _iso_cols(df: DataFrame, cols: list[str]) -> DataFrame:
    """Format timestamps as ISO strings with an explicit UTC offset before collecting,
    so they can't be misread in the driver's local time zone."""
    for c in cols:
        df = df.withColumn(c, F.date_format(c, ISO))
    return df


def make_trades_writer(sink: PostgresSink, lake_dir: str):
    def write(batch: DataFrame, batch_id: int) -> None:
        batch = batch.persist()
        try:
            n = batch.count()
            if n == 0:
                sink.write_bars("trades", batch_id, [], 0)
                return
            # 1) Archive the clean trades. Each batch gets its own folder, overwritten on
            #    retry, so the archive can't get duplicates either.
            (
                batch.withColumn("trade_date", F.to_date("event_time"))
                .write.mode("overwrite")
                .partitionBy("symbol", "trade_date")
                .parquet(f"{lake_dir}/trades/batch_id={batch_id}")
            )
            # 2) Partial minute bars for this batch -> merged into Postgres with alerts.
            bars = _iso_cols(minute_bars(batch), ["bucket", "first_event_time", "last_event_time", "last_ingest_time"])
            rows = []
            for r in bars.collect():
                d = r.asDict()
                for c in ("bucket", "first_event_time", "last_event_time", "last_ingest_time"):
                    d[c] = datetime.fromisoformat(d[c]) if d[c] else None
                rows.append(d)
            stats = sink.write_bars("trades", batch_id, rows, n)
            log.info("batch %s: %s trades -> %s", batch_id, n, stats)
        finally:
            batch.unpersist()

    return write


def make_dead_letter_writer(sink: PostgresSink):
    def write(batch: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch.limit(10_000).collect()]
        if rows:
            sink.write_dead_letters("dead_letters", batch_id, rows)
            log.warning("batch %s: %s malformed messages sent to dead_letters", batch_id, len(rows))

    return write


class ProgressListener(StreamingQueryListener):
    """Save Spark's progress report for every batch: throughput, timing, late rows dropped."""

    def __init__(self, sink: PostgresSink):
        self.sink = sink

    def onQueryStarted(self, event):  # noqa: N802 (Spark's method names)
        log.info("query started: %s", event.name)

    def onQueryProgress(self, event):  # noqa: N802
        p = event.progress
        ops = p.stateOperators or []
        watermark = (p.eventTime or {}).get("watermark")
        try:
            self.sink.write_progress(
                {
                    "query_name": p.name or "unnamed",
                    "batch_id": p.batchId,
                    "reported_at": datetime.fromisoformat(p.timestamp.replace("Z", "+00:00")),
                    "input_rows": p.numInputRows,
                    "input_rows_per_sec": p.inputRowsPerSecond,
                    "processed_rows_per_sec": p.processedRowsPerSecond,
                    "batch_duration_ms": p.batchDuration,
                    # Spark reports 1970-01-01 until it has seen any data: store that as "no watermark yet"
                    "watermark": (
                        datetime.fromisoformat(watermark.replace("Z", "+00:00"))
                        if watermark and not watermark.startswith("1970")
                        else None
                    ),
                    "dropped_late_rows": sum(o.numRowsDroppedByWatermark for o in ops),
                    "state_rows": sum(o.numRowsTotal for o in ops),
                }
            )
        except Exception:  # never let monitoring take the pipeline down
            log.exception("could not record progress")

    def onQueryIdle(self, event):  # noqa: N802
        pass

    def onQueryTerminated(self, event):  # noqa: N802
        log.info("query terminated: %s", event.id)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", choices=["kafka", "files"], default="kafka")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "trades"))
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--max-per-trigger", type=int, default=200_000)
    p.add_argument("--input-dir", default="data/incoming")
    p.add_argument("--max-files-per-trigger", type=int, default=20)
    p.add_argument("--pg-dsn", default=os.getenv("PG_DSN", "postgresql://market:market@localhost:5432/market"))
    p.add_argument("--checkpoint-dir", default=os.getenv("CHECKPOINT_DIR", "data/checkpoints"))
    p.add_argument("--lake-dir", default=os.getenv("LAKE_DIR", "data/lake"))
    p.add_argument("--watermark", default="2 minutes", help="how late a trade may arrive and still count")
    p.add_argument("--trigger", default="5 seconds")
    p.add_argument("--available-now", action="store_true", help="process what's there, then stop")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    sink = PostgresSink(args.pg_dsn)
    sink.ensure_schema()
    spark = build_spark(args.source)
    spark.sparkContext.setLogLevel("WARN")
    listener = ProgressListener(sink)
    spark.streams.addListener(listener)

    parsed = parse(read_source(spark, args))
    trigger = {"availableNow": True} if args.available_now else {"processingTime": args.trigger}

    trades_q = (
        dedupe(valid_trades(parsed), args.watermark)
        .writeStream.queryName("trades")
        .foreachBatch(make_trades_writer(sink, args.lake_dir))
        .option("checkpointLocation", f"{args.checkpoint_dir}/trades")
        .trigger(**trigger)
        .start()
    )
    dead_q = (
        invalid_messages(parsed)
        .writeStream.queryName("dead_letters")
        .foreachBatch(make_dead_letter_writer(sink))
        .option("checkpointLocation", f"{args.checkpoint_dir}/dead_letters")
        .trigger(**trigger)
        .start()
    )
    log.info("streaming started at %s", datetime.now(UTC).isoformat(timespec="seconds"))
    try:
        for q in (trades_q, dead_q):
            q.awaitTermination()
    finally:
        # Let the listener finish its last report before Python exits.
        spark.streams.removeListener(listener)
        spark.stop()


if __name__ == "__main__":
    main()
