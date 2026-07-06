#!/usr/bin/env python3
"""
stream_producer.py
-------------------
Reads NYC TLC taxi trip data (Parquet or CSV) and replays it into the Kafka
topic `taxi-trips-stream` at a controlled, jittered rate (default 10-50
events/sec), simulating a live stream of taxi trip events.

Usage
-----
    python stream_producer.py --data yellow_tripdata_2024-01.parquet
    python stream_producer.py --data trips.csv --min-rate 20 --max-rate 40
    python stream_producer.py --data trips.parquet --loop --shuffle

Design notes
------------
- Rate control: for every message we sleep for 1 / target_rate seconds,
  where target_rate is redrawn from Uniform(min_rate, max_rate) every
  `--rate-jitter-every` messages. This produces a bursty-but-bounded
  10-50 msg/s stream rather than a perfectly metronomic one, which is more
  representative of real taxi dispatch traffic.
- Partitioning: records are keyed by PULocationID (pickup location) so that
  all trips originating from the same zone land on the same partition,
  preserving per-zone ordering for downstream stateful aggregations.
- Delivery: uses acks='all' with idempotence enabled so no message is
  silently dropped or duplicated by a producer-side retry.
- Observability: exposes Prometheus metrics on :8000/metrics
  (messages_sent_total, send_errors_total, current send rate gauge) so
  Prometheus/Grafana can chart producer throughput and error rate.
"""

import argparse
import csv
import json
import logging
import random
import signal
import sys
import time
from datetime import datetime, date, timezone
from pathlib import Path
from typing import Iterator, Optional

from confluent_kafka import Producer

try:
    from prometheus_client import Counter, Gauge, start_http_server
    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("taxi-producer")

# Columns we care about across the common NYC TLC schema variants
# (yellow / green / FHV taxi data all differ slightly in naming).
COLUMN_ALIASES = {
    "pickup_datetime": ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"],
    "dropoff_datetime": ["tpep_dropoff_datetime", "lpep_dropoff_datetime", "dropoff_datetime"],
    "passenger_count": ["passenger_count"],
    "trip_distance": ["trip_distance"],
    "pu_location_id": ["PULocationID", "pu_location_id"],
    "do_location_id": ["DOLocationID", "do_location_id"],
    "payment_type": ["payment_type"],
    "fare_amount": ["fare_amount"],
    "tip_amount": ["tip_amount"],
    "total_amount": ["total_amount"],
    "vendor_id": ["VendorID", "vendor_id"],
}

# ------------------------------ metrics -------------------------------- #

if PROMETHEUS_AVAILABLE:
    MESSAGES_SENT = Counter("taxi_producer_messages_sent_total", "Total messages published")
    SEND_ERRORS = Counter("taxi_producer_send_errors_total", "Total send failures")
    CURRENT_RATE = Gauge("taxi_producer_target_rate_eps", "Current target send rate (events/sec)")
    RECORDS_READ = Counter("taxi_producer_records_read_total", "Total source records read")


def _default(o):
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    return str(o)


def _normalize_row(raw: dict) -> dict:
    """Map a raw source row (parquet/csv, whichever columns are present)
    onto a stable event schema using COLUMN_ALIASES."""
    event = {}
    for canonical, aliases in COLUMN_ALIASES.items():
        for alias in aliases:
            if alias in raw and raw[alias] is not None:
                event[canonical] = raw[alias]
                break
        else:
            event[canonical] = None
    event["ingested_at"] = datetime.now(timezone.utc).isoformat()
    return event


def read_records(path: Path, shuffle: bool = False) -> Iterator[dict]:
    """Yield normalized dict records from a Parquet or CSV file.

    Parquet is read in row-group batches via pyarrow to avoid loading an
    entire multi-GB file into memory at once. CSV is streamed row by row.
    """
    suffix = path.suffix.lower()

    if suffix == ".parquet":
        import pyarrow.parquet as pq

        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(batch_size=10_000):
            df = batch.to_pandas()
            if shuffle:
                df = df.sample(frac=1.0)
            for record in df.to_dict(orient="records"):
                yield _normalize_row(record)

    elif suffix == ".csv":
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader) if shuffle else reader
            if shuffle:
                random.shuffle(rows)
            for row in rows:
                yield _normalize_row(row)
    else:
        raise ValueError(f"Unsupported file type: {suffix} (expected .parquet or .csv)")


def build_producer(bootstrap_servers: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "linger.ms": 5,
        "compression.type": "snappy",
    })


class RateLimiter:
    """Emits a sleep interval targeting a randomly-drawn rate in
    [min_rate, max_rate] events/sec, redrawn every `jitter_every` sends
    so throughput wanders within the band instead of staying fixed."""

    def __init__(self, min_rate: float, max_rate: float, jitter_every: int = 25):
        self.min_rate = min_rate
        self.max_rate = max_rate
        self.jitter_every = jitter_every
        self._count = 0
        self._current_rate = random.uniform(min_rate, max_rate)

    def sleep(self):
        if self._count % self.jitter_every == 0:
            self._current_rate = random.uniform(self.min_rate, self.max_rate)
            if PROMETHEUS_AVAILABLE:
                CURRENT_RATE.set(self._current_rate)
        self._count += 1
        time.sleep(1.0 / self._current_rate)


def run(args):
    data_path = Path(args.data)
    if not data_path.exists():
        log.error("Data file not found: %s", data_path)
        sys.exit(1)

    if PROMETHEUS_AVAILABLE and args.metrics_port:
        start_http_server(args.metrics_port)
        log.info("Prometheus metrics available at :%d/metrics", args.metrics_port)
    elif args.metrics_port:
        log.warning("prometheus_client not installed; metrics endpoint disabled")

    producer = build_producer(args.bootstrap_servers)
    limiter = RateLimiter(args.min_rate, args.max_rate, args.rate_jitter_every)

    shutdown = {"flag": False}

    def _handle_sigint(signum, frame):
        log.info("Shutdown signal received, flushing producer...")
        shutdown["flag"] = True

    signal.signal(signal.SIGINT, _handle_sigint)
    signal.signal(signal.SIGTERM, _handle_sigint)

    sent = 0
    errors = 0
    start_time = time.time()

    def delivery_callback(err, msg):
        nonlocal errors
        if err is not None:
            errors += 1
            if PROMETHEUS_AVAILABLE:
                SEND_ERRORS.inc()
            log.warning("Delivery failed: %s", err)

    log.info(
        "Starting stream: file=%s topic=%s rate=%s-%s evt/s loop=%s",
        data_path, args.topic, args.min_rate, args.max_rate, args.loop,
    )

    try:
        while True:
            for record in read_records(data_path, shuffle=args.shuffle):
                if shutdown["flag"]:
                    raise KeyboardInterrupt

                if PROMETHEUS_AVAILABLE:
                    RECORDS_READ.inc()

                key = record.get("pu_location_id")
                key_bytes = str(key).encode("utf-8") if key is not None else None
                value_bytes = json.dumps(record, default=_default).encode("utf-8")

                try:
                    producer.produce(args.topic, key=key_bytes, value=value_bytes, callback=delivery_callback)
                except BufferError:
                    log.warning("Producer local queue full, polling to drain before retrying send...")
                    producer.poll(1.0)
                    producer.produce(args.topic, key=key_bytes, value=value_bytes, callback=delivery_callback)

                producer.poll(0)  # non-blocking: serve any ready delivery callbacks

                sent += 1
                if PROMETHEUS_AVAILABLE:
                    MESSAGES_SENT.inc()

                if sent % 500 == 0:
                    elapsed = time.time() - start_time
                    log.info(
                        "Sent %d records (%.1f evt/s avg, %d errors)",
                        sent, sent / elapsed if elapsed > 0 else 0, errors,
                    )

                limiter.sleep()

            if not args.loop:
                break
            log.info("Reached end of file, looping (--loop set)")

    except KeyboardInterrupt:
        pass
    finally:
        log.info("Flushing remaining messages...")
        remaining = producer.flush(timeout=30)
        if remaining > 0:
            log.warning("%d messages were still unflushed after timeout", remaining)
        elapsed = time.time() - start_time
        log.info(
            "Done. Sent %d records in %.1fs (%.1f evt/s avg), %d errors",
            sent, elapsed, sent / elapsed if elapsed > 0 else 0, errors,
        )


def parse_args():
    p = argparse.ArgumentParser(description="NYC taxi trip Kafka stream producer")
    p.add_argument("--data", required=True, help="Path to NYC taxi .parquet or .csv file")
    p.add_argument("--bootstrap-servers", default="localhost:19092,localhost:29092,localhost:39092",
                    help="Comma-separated Kafka bootstrap servers")
    p.add_argument("--topic", default="taxi-trips-stream", help="Kafka topic to publish to")
    p.add_argument("--min-rate", type=float, default=10.0, help="Minimum events/sec")
    p.add_argument("--max-rate", type=float, default=50.0, help="Maximum events/sec")
    p.add_argument("--rate-jitter-every", type=int, default=25,
                    help="Redraw target rate every N messages")
    p.add_argument("--loop", action="store_true", help="Replay the file indefinitely")
    p.add_argument("--shuffle", action="store_true",
                    help="Shuffle record order (simulates less-ordered live traffic)")
    p.add_argument("--metrics-port", type=int, default=8000,
                    help="Port for Prometheus /metrics endpoint (0 to disable)")
    return p.parse_args()


if __name__ == "__main__":
    run(parse_args())
