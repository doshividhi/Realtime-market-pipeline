"""Spark logic, kept separate from I/O so it can be tested on files instead of Kafka."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

TRADE_SCHEMA = StructType(
    [
        StructField("trade_id", StringType()),
        StructField("symbol", StringType()),
        StructField("price", DoubleType()),
        StructField("size", DoubleType()),
        StructField("side", StringType()),
        StructField("event_time", StringType()),
        StructField("ingest_time", StringType()),
        StructField("source", StringType()),
    ]
)


def parse(raw: DataFrame) -> DataFrame:
    """Turn raw message text (column `value`) into typed trades plus a `reason` column.

    reason is null for a good trade, otherwise says what was wrong. Bad messages are
    kept and sent to the dead-letter table instead of crashing the job.
    """
    t = F.from_json(F.col("value"), TRADE_SCHEMA)
    df = raw.select(F.col("value").alias("raw"), t.alias("t")).select("raw", "t.*")
    df = df.withColumn("event_time", F.to_timestamp("event_time")).withColumn(
        "ingest_time", F.to_timestamp("ingest_time")
    )
    reason: Column = (
        F.when(F.col("trade_id").isNull() & F.col("symbol").isNull(), "not a trade message")
        .when(F.col("trade_id").isNull() | F.col("symbol").isNull(), "missing trade_id or symbol")
        .when(F.col("event_time").isNull(), "bad or missing event_time")
        .when(~(F.col("price") > 0), "price must be positive")
        .when(~(F.col("size") > 0), "size must be positive")
        .when(~F.col("side").isin("buy", "sell"), "side must be buy or sell")
    )
    return df.withColumn("reason", reason)


def valid_trades(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("reason").isNull()).drop("reason", "raw")


def invalid_messages(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("reason").isNotNull()).select("raw", "reason")


def dedupe(trades: DataFrame, watermark: str) -> DataFrame:
    """Drop resent trades, and trades that arrive later than the watermark allows.

    The watermark trails the newest event time seen. State for each trade_id is kept
    only that long, so memory stays bounded however long the stream runs.
    """
    return trades.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(["symbol", "trade_id"])


def minute_bars(trades: DataFrame) -> DataFrame:
    """Aggregate one batch of trades into partial 1-minute bars.

    The database merges these partials, so a minute that spans several batches
    (or gets a late trade) ends up with the correct open, high, low, close and volume.
    """
    key = F.struct("event_time", "trade_id")  # earliest/latest trade, with a tie-break
    return trades.groupBy(F.date_trunc("minute", "event_time").alias("bucket"), "symbol").agg(
        F.min_by("price", key).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", key).alias("close"),
        F.sum("size").alias("volume"),
        F.sum(F.col("price") * F.col("size")).alias("notional"),
        F.count("*").cast("int").alias("trades"),
        F.sum(F.when(F.col("side") == "buy", F.col("size")).otherwise(0.0)).alias("buy_volume"),
        F.min("event_time").alias("first_event_time"),
        F.max("event_time").alias("last_event_time"),
        F.max("ingest_time").alias("last_ingest_time"),
    )
