"""Where trades go: Kafka in the real pipeline, files for local runs and tests."""

from __future__ import annotations

import logging
import os
import sys
import uuid
from pathlib import Path

from .schema import Trade

log = logging.getLogger(__name__)


class KafkaSink:
    """Publishes each trade as JSON to a Kafka topic, keyed by symbol.

    Keying by symbol keeps each coin's trades in order on one partition.
    The idempotent producer (acks=all) means a retry after a network blip can't
    write the same message twice.
    """

    def __init__(self, bootstrap: str, topic: str):
        from confluent_kafka import Producer

        self.topic = topic
        self.delivered = 0
        self.failed = 0
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 20,  # batch messages for up to 20 ms: much higher throughput
                "compression.type": "lz4",
                "client.id": "market-producer",
            }
        )

    def _on_delivery(self, err, msg) -> None:
        if err:
            self.failed += 1
            log.error("delivery failed: %s", err)
        else:
            self.delivered += 1

    def send(self, trade: Trade) -> None:
        while True:
            try:
                self.producer.produce(
                    self.topic, key=trade.symbol.encode(), value=trade.to_json(), on_delivery=self._on_delivery
                )
                break
            except BufferError:  # local queue full: wait for Kafka to catch up
                self.producer.poll(0.1)
        self.producer.poll(0)

    def close(self) -> None:
        self.producer.flush(30)


class FileSink:
    """Writes JSON-lines files that Spark's file source can stream from.

    Each file is written under a temporary name and then renamed, so Spark never
    reads a half-written file.
    """

    def __init__(self, out_dir: str | Path, rows_per_file: int = 2000):
        self.out_dir = Path(out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.rows_per_file = rows_per_file
        self.buffer: list[bytes] = []
        self.delivered = 0
        self.failed = 0

    def send(self, trade: Trade) -> None:
        self.buffer.append(trade.to_json())
        if len(self.buffer) >= self.rows_per_file:
            self.flush()

    def send_raw(self, line: bytes) -> None:
        """For tests: write a line exactly as given (e.g. a malformed message)."""
        self.buffer.append(line)

    def flush(self) -> None:
        if not self.buffer:
            return
        name = f"trades-{uuid.uuid4().hex}.json"
        tmp = self.out_dir / f".{name}.tmp"
        tmp.write_bytes(b"\n".join(self.buffer) + b"\n")
        os.replace(tmp, self.out_dir / name)
        self.delivered += len(self.buffer)
        self.buffer = []

    def close(self) -> None:
        self.flush()


class StdoutSink:
    delivered = 0
    failed = 0

    def send(self, trade: Trade) -> None:
        sys.stdout.write(trade.to_json().decode() + "\n")
        self.delivered += 1

    def close(self) -> None:
        sys.stdout.flush()
