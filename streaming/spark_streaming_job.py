#!/usr/bin/env python3
"""
spark_streaming_job.py
-----------------------
Structured Streaming application for the taxi trip pipeline.

For every micro-batch it:
  1. Parses raw JSON events from `taxi-trips-stream`.
  2. Appends the parsed events, as-is, into PostgreSQL `raw_trips`
     (the analytical/raw table).
  3. Maintains a 10-minute sliding window (5-minute slide) aggregation per
     pickup zone (trip count, avg distance, avg fare, total revenue) and
     upserts each window's result into `zone_window_agg` via
     INSERT ... ON CONFLICT (window_start, pu_location_id) DO UPDATE.

Metrics:
  - Exposes a Prometheus endpoint on :8001/metrics with batch duration,
    input/processing rows-per-second, and a true consumer-lag gauge
    computed by diffing Spark's committed Kafka offsets against the
    brokers' actual latest offsets (Structured Streaming does not commit
    offsets back to Kafka, so kafka-exporter alone cannot report this
    query's lag — this listener fills that gap).
  - Also enables Spark's built-in PrometheusServlet (driver/executor JVM
    metrics) via metrics.properties, scraped from :4040/metrics/prometheus.

Run (see docker-compose `spark-streaming` service, or locally):
    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.postgresql:postgresql:42.7.4 \
      --conf spark.ui.prometheus.enabled=true \
      --conf spark.metrics.conf=metrics.properties \
      spark_streaming_job.py
"""

import json
import logging
import os
import time

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, avg, sum as spark_sum,
    lit, unix_timestamp, coalesce,
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
)
from pyspark.sql.streaming import StreamingQueryListener

from prometheus_client import start_http_server, Gauge, Counter

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
log = logging.getLogger("taxi-spark-job")

# --------------------------------------------------------------------- #
# Configuration (env-overridable so the same image runs in compose/EMR/K8s)
# --------------------------------------------------------------------- #
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "taxi-trips-stream")
KAFKA_CONSUMER_GROUP = os.environ.get("KAFKA_CONSUMER_GROUP", "taxi-spark-streaming")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "taxi")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "taxi")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "taxi_pw")
POSTGRES_JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
CHECKPOINT_ROOT = os.environ.get("CHECKPOINT_ROOT", "/tmp/checkpoints")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8001"))
WINDOW_DURATION = os.environ.get("WINDOW_DURATION", "10 minutes")
WINDOW_SLIDE = os.environ.get("WINDOW_SLIDE", "5 minutes")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "2 minutes")

EVENT_SCHEMA = StructType([
    StructField("pickup_datetime", StringType()),
    StructField("dropoff_datetime", StringType()),
    StructField("passenger_count", IntegerType()),
    StructField("trip_distance", DoubleType()),
    StructField("pu_location_id", IntegerType()),
    StructField("do_location_id", IntegerType()),
    StructField("payment_type", IntegerType()),
    StructField("fare_amount", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("vendor_id", IntegerType()),
    StructField("ingested_at", StringType()),
])

# --------------------------------------------------------------------- #
# Prometheus metrics (served directly from the driver process)
# --------------------------------------------------------------------- #
BATCHES_PROCESSED = Counter("taxi_spark_batches_processed_total", "Micro-batches completed", ["query"])
INPUT_ROWS_TOTAL = Counter("taxi_spark_input_rows_total", "Total input rows consumed", ["query"])
INPUT_ROWS_PER_SEC = Gauge("taxi_spark_input_rows_per_second", "Input rows/sec", ["query"])
PROCESSED_ROWS_PER_SEC = Gauge("taxi_spark_processed_rows_per_second", "Processed rows/sec", ["query"])
BATCH_DURATION_MS = Gauge("taxi_spark_batch_duration_ms", "Micro-batch wall-clock duration", ["query"])
CONSUMER_LAG_RECORDS = Gauge("taxi_spark_estimated_consumer_lag_records", "Latest broker offset minus Spark's committed offset, summed across partitions")


_lag_probe_consumer = None  # lazily created, reused across batches rather than reconnecting every time


def _get_lag_probe_consumer():
    global _lag_probe_consumer
    if _lag_probe_consumer is None:
        from confluent_kafka import Consumer

        _lag_probe_consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"{KAFKA_CONSUMER_GROUP}-lag-probe",
            "enable.auto.commit": False,
        })
    return _lag_probe_consumer


def _true_kafka_lag(end_offset_json: dict) -> int:
    """Compute true consumer lag: sum over all partitions of
    (latest offset available on the broker) - (offset Spark has processed
    up to, per its own progress report). Structured Streaming never commits
    offsets to Kafka itself, so this is computed directly against the
    brokers rather than relying on a committed consumer-group position."""
    try:
        from confluent_kafka import TopicPartition

        consumer = _get_lag_probe_consumer()
        topic_offsets = end_offset_json.get(KAFKA_TOPIC, {})

        lag = 0
        for partition_str, spark_offset in topic_offsets.items():
            tp = TopicPartition(KAFKA_TOPIC, int(partition_str))
            _low, high = consumer.get_watermark_offsets(tp, timeout=5.0, cached=False)
            lag += max(0, high - spark_offset)
        return lag
    except Exception as exc:
        log.warning("Could not compute true Kafka lag: %s", exc)
        return -1


class PrometheusStreamingListener(StreamingQueryListener):
    """Bridges Spark's StreamingQueryProgress events into Prometheus
    metrics — this is how we get batch duration, throughput, and
    consumer lag without needing Spark's JMX/Graphite sinks."""

    def onQueryStarted(self, event):
        log.info("Streaming query started: %s (id=%s)", event.name, event.id)

    def onQueryProgress(self, event):
        progress = event.progress
        query_name = progress.name or str(progress.id)[:8]

        BATCHES_PROCESSED.labels(query=query_name).inc()
        BATCH_DURATION_MS.labels(query=query_name).set(progress.batchDuration)
        INPUT_ROWS_TOTAL.labels(query=query_name).inc(progress.numInputRows)
        INPUT_ROWS_PER_SEC.labels(query=query_name).set(progress.inputRowsPerSecond or 0)
        PROCESSED_ROWS_PER_SEC.labels(query=query_name).set(progress.processedRowsPerSecond or 0)

        for source in progress.sources:
            if source.description and "KafkaV2" in source.description or source.endOffset:
                try:
                    end_offset = json.loads(source.endOffset) if isinstance(source.endOffset, str) else source.endOffset
                    lag = _true_kafka_lag(end_offset)
                    if lag >= 0:
                        CONSUMER_LAG_RECORDS.set(lag)
                except Exception as exc:
                    log.debug("Lag parse skipped: %s", exc)

    def onQueryTerminated(self, event):
        log.info("Streaming query terminated: id=%s", event.id)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("taxi-trip-streaming-etl")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


def read_events(spark: SparkSession) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("kafka.group.id", KAFKA_CONSUMER_GROUP)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("pickup_datetime", to_timestamp("pickup_datetime"))
        .withColumn("dropoff_datetime", to_timestamp("dropoff_datetime"))
        .withColumn("ingested_at", to_timestamp("ingested_at"))
        .withColumn("pu_location_id", coalesce(col("pu_location_id"), lit(-1)))
        .filter(col("pickup_datetime").isNotNull())
    )
    return parsed


def write_raw_batch(batch_df: DataFrame, batch_id: int):
    """foreachBatch sink: append raw events into Postgres's raw_trips table."""
    count_rows = batch_df.count()
    if count_rows == 0:
        return
    (
        batch_df.write.format("jdbc")
        .option("url", POSTGRES_JDBC_URL)
        .option("dbtable", "raw_trips")
        .option("driver", "org.postgresql.Driver")
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("batchsize", "5000")
        .mode("append")
        .save()
    )
    log.info("[raw] batch=%d wrote %d rows to raw_trips", batch_id, count_rows)


_pg_upsert_conn = None  # lazily created, reused across batches rather than reconnecting every time


def _get_pg_upsert_connection():
    global _pg_upsert_conn
    if _pg_upsert_conn is None or _pg_upsert_conn.closed:
        import psycopg2

        _pg_upsert_conn = psycopg2.connect(
            host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=POSTGRES_DB,
            user=POSTGRES_USER, password=POSTGRES_PASSWORD,
        )
        _pg_upsert_conn.autocommit = True
    return _pg_upsert_conn


def upsert_aggregation_batch(batch_df: DataFrame, batch_id: int):
    """foreachBatch sink: upsert windowed aggregation rows into Postgres.

    Unlike ClickHouse's ReplacingMergeTree (append + lazy background dedup),
    Postgres has no engine-level equivalent, so the upsert is done explicitly
    here via INSERT ... ON CONFLICT DO UPDATE — which Spark's built-in JDBC
    writer doesn't support natively. The aggregated rows for one micro-batch
    (one row per pickup zone per open window) are small enough to collect to
    the driver and upsert directly via psycopg2, rather than needing a
    distributed write path. Each row carries `version` = current unix time in
    milliseconds, and the WHERE clause below guards against an out-of-order
    micro-batch overwriting a newer result with a stale one."""
    rows = (
        batch_df
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("pu_location_id"),
            col("trip_count"),
            col("avg_trip_distance"),
            col("avg_fare"),
            col("total_revenue"),
        )
        .collect()
    )
    if not rows:
        return

    version = int(time.time() * 1000)
    values = [
        (r.window_start, r.window_end, r.pu_location_id, r.trip_count,
         r.avg_trip_distance, r.avg_fare, r.total_revenue, version)
        for r in rows
    ]

    import psycopg2.extras

    conn = _get_pg_upsert_connection()
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO zone_window_agg
                (window_start, window_end, pu_location_id, trip_count,
                 avg_trip_distance, avg_fare, total_revenue, version)
            VALUES %s
            ON CONFLICT (window_start, pu_location_id) DO UPDATE SET
                window_end        = EXCLUDED.window_end,
                trip_count        = EXCLUDED.trip_count,
                avg_trip_distance = EXCLUDED.avg_trip_distance,
                avg_fare          = EXCLUDED.avg_fare,
                total_revenue     = EXCLUDED.total_revenue,
                updated_at        = now(),
                version           = EXCLUDED.version
            WHERE EXCLUDED.version >= zone_window_agg.version
            """,
            values,
        )
    log.info("[agg] batch=%d upserted %d window rows (version=%d)", batch_id, len(values), version)


def main():
    start_http_server(METRICS_PORT)
    log.info("Prometheus metrics at :%d/metrics", METRICS_PORT)

    spark = build_spark()
    spark.streams.addListener(PrometheusStreamingListener())

    events = read_events(spark)

    # --- Query 1: raw append-only sink -------------------------------
    raw_query = (
        events.writeStream
        .foreachBatch(write_raw_batch)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/raw")
        .trigger(processingTime="10 seconds")
        .queryName("raw_ingest")
        .start()
    )

    # --- Query 2: sliding window aggregation + upsert -----------------
    windowed = (
        events
        .withWatermark("pickup_datetime", WATERMARK_DELAY)
        .groupBy(
            window(col("pickup_datetime"), WINDOW_DURATION, WINDOW_SLIDE),
            col("pu_location_id"),
        )
        .agg(
            count("*").alias("trip_count"),
            avg("trip_distance").alias("avg_trip_distance"),
            avg("fare_amount").alias("avg_fare"),
            spark_sum("total_amount").alias("total_revenue"),
        )
    )
    agg_query = (
        windowed.writeStream
        .outputMode("update")
        .foreachBatch(upsert_aggregation_batch)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/agg")
        .trigger(processingTime="30 seconds")
        .queryName("zone_window_agg")
        .start()
    )

    log.info("Streaming queries running: raw_ingest, zone_window_agg")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
