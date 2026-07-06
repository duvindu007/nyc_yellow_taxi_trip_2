# NYC taxi trip streaming pipeline

Local, Docker-based real-time pipeline: NYC TLC taxi trip files -> Kafka ->
Spark Structured Streaming ETL -> PostgreSQL, with Prometheus/Grafana
observability end to end.

## Components

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka, 3-broker cluster (KRaft mode, no Zookeeper) |
| Stream producer | Python (`confluent-kafka`), reads Parquet/CSV, publishes at 10-50 evt/s |
| Streaming ETL | PySpark Structured Streaming — sliding-window aggregation + raw sink |
| Storage | PostgreSQL: `raw_trips` (plain append-only table) + `zone_window_agg` (upserted via `INSERT ... ON CONFLICT`) |
| Monitoring | Prometheus + Grafana (auto-provisioned dashboard) + `kafka-exporter` |
| Topic UI | `kafka-ui` (optional, for eyeballing partitions/offsets) |

## 1. Bring up the infrastructure

```bash
docker compose up -d
```

This will:
- Start `kafka1`, `kafka2`, `kafka3` as a 3-node KRaft cluster.
- Run `kafka-topic-init` once, creating `taxi-trips-stream` with **6 partitions** and **replication factor 3**, then exit.
- Start `postgres` (:5432) and load `postgres/init.sql` (creates `raw_trips` and `zone_window_agg`) on first boot.
- Start `spark-streaming`, which submits `streaming/spark_streaming_job.py` and begins consuming as soon as Postgres is healthy.
- Start `prometheus` (:9090), scraping the Kafka cluster, the producer, and the Spark job's two metrics endpoints.
- Start `grafana` (:3000, login `admin`/`admin`) with the Prometheus datasource and the "Taxi Streaming Pipeline" dashboard **already provisioned** — no manual setup.
- Start `kafka-ui` (:8080).

Check the topic:

```bash
docker exec kafka1 kafka-topics --bootstrap-server kafka1:9092 --describe --topic taxi-trips-stream
```

## 2. Get sample data & run the producer

```bash
curl -o yellow_tripdata_2024-01.parquet \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet

cd producer && pip install -r requirements.txt
python stream_producer.py \
  --data ../yellow_tripdata_2024-01.parquet \
  --bootstrap-servers localhost:19092,localhost:29092,localhost:39092 \
  --min-rate 10 --max-rate 50 --loop
```

See the previous section of this doc history for full producer flag reference
(`--shuffle`, `--metrics-port`, rate jitter behavior, partition keying by
`PULocationID`).

## 3. Streaming ETL: `streaming/spark_streaming_job.py`

Runs automatically as the `spark-streaming` container. It maintains **two**
concurrent streaming queries against the same Kafka source:

**Query 1 — `raw_ingest`**: parses every event and appends it, unmodified,
into `raw_trips` (append-only, 10s micro-batches).

**Query 2 — `zone_window_agg`**: a **10-minute sliding window with a 5-minute
slide**, grouped by pickup zone (`pu_location_id`), computing:
- `trip_count`, `avg_trip_distance`, `avg_fare`, `total_revenue`

Each windowed result is **upserted** into `zone_window_agg` via
`INSERT ... ON CONFLICT (window_start, pu_location_id) DO UPDATE`. Every
emitted row carries a `version` = current epoch-ms, and the update clause is
guarded with `WHERE EXCLUDED.version >= zone_window_agg.version` so an
out-of-order micro-batch can't clobber a newer result with a stale one.
Unlike ClickHouse's `ReplacingMergeTree` (append + lazy background dedup),
Postgres applies this upsert immediately and transactionally — a read right
after a write always sees the latest version, no `FINAL` / `argMax` pattern
needed. A 2-minute watermark bounds how long a window stays open for
late-arriving events before it's finalized.

Query the aggregation table:

```sql
SELECT * FROM zone_window_agg ORDER BY window_start DESC LIMIT 20;
```

Run it outside Docker (e.g. against a real cluster) with:

```bash
pip install -r streaming/requirements.txt   # installs pyspark, confluent-kafka, psycopg2-binary, prometheus-client
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.postgresql:postgresql:42.7.4 \
  --conf spark.ui.prometheus.enabled=true \
  --conf spark.metrics.conf=streaming/metrics.properties \
  streaming/spark_streaming_job.py
```

(Match the `spark-sql-kafka-0-10` connector version to whatever local Spark
version `pyspark` installs — check with `pyspark --version` — since the
connector must match your Spark version exactly.)

## 4. Monitoring & observability

Three Prometheus scrape targets cover the whole pipeline (see
`monitoring/prometheus.yml`):

| Target | Port | What it reports |
|---|---|---|
| `kafka-exporter` | 9308 | Broker count, under-replicated partitions, topic offsets, committed consumer-group lag |
| producer `/metrics` | 8000 | `taxi_producer_messages_sent_total`, `taxi_producer_send_errors_total`, `taxi_producer_target_rate_eps` |
| Spark app `/metrics` | 8001 | `taxi_spark_batch_duration_ms`, `taxi_spark_input_rows_per_second`, `taxi_spark_processed_rows_per_second`, `taxi_spark_estimated_consumer_lag_records` |
| Spark JVM `/metrics/prometheus` | 4040 | driver/executor JVM metrics (Spark's built-in `PrometheusServlet`) |

**Why a custom lag metric?** Structured Streaming does not commit offsets
back to Kafka the way a classic consumer does, so `kafka-exporter`'s
`kafka_consumergroup_lag` cannot see this query's true position.
`spark_streaming_job.py` registers a `StreamingQueryListener` that, on every
micro-batch, diffs Spark's own committed end-offsets against the brokers'
actual latest offsets (via a direct `confluent-kafka` `get_watermark_offsets()`
call) and publishes the result as `taxi_spark_estimated_consumer_lag_records`.
This is the number to alert on for real processing lag.

**Note on the Docker container's Python version**: the official `spark:3.5.5-python3`
image ships Python 3.8, and current `confluent-kafka` releases (2.11+) no
longer publish prebuilt wheels for it — installing the latest version there
would fall back to a source build that fails without `librdkafka` headers.
The `spark-streaming` service therefore pins `confluent-kafka==2.0.2`
specifically (the newest version confirmed to ship a `cp38` wheel), while
`streaming/requirements.txt` (for running the job outside Docker on your own,
presumably newer, Python) uses the current version. If `confluent-kafka`
still fails to install for any reason, the container logs a warning and
continues — the lag gauge just reports `-1` until it's available; everything
else (raw ingestion, windowed aggregation, Postgres writes) is unaffected.

**Grafana** (http://localhost:3000, `admin`/`admin`) auto-loads one
dashboard, "Taxi Streaming Pipeline - Overview", with four rows:
- **Kafka cluster health** — brokers up, under-replicated partitions, partition count, min in-sync replicas.
- **Consumer lag** — the Spark-side true lag gauge, plus any committed-group lag from `kafka-exporter`.
- **Pipeline throughput** — producer send rate vs. its target band, Spark input/processed rows-per-second, broker offset growth.
- **Errors** — producer send-error rate, Spark batches processed per minute.

Dashboard JSON lives at `monitoring/grafana/dashboards/taxi-pipeline-dashboard.json`
if you want to fork or extend it.

## Notes on Linux vs Docker Desktop

`docker-compose.yml`'s `prometheus` service already sets
`extra_hosts: host.docker.internal:host-gateway`, which is a no-op on Docker
Desktop and required on native Linux for Prometheus to reach the
host-run producer's `:8000/metrics`.

---

# Production architecture: scaling to 50,000 events/sec

The local setup above tops out well under 1,000 events/sec (single-machine
Kafka, one Spark driver, one Postgres node). Getting to a sustained
**50,000 events/sec** — roughly **50x** this demo, and a genuinely
large workload — means every layer changes from "a container" to "a managed,
horizontally-scaled, multi-AZ service." Below is the design, with the
capacity math behind each number.

## Capacity baseline

| Assumption | Value |
|---|---|
| Target sustained throughput | 50,000 events/sec |
| Avg event size (JSON, taxi trip) | ~0.7–1 KB |
| Raw ingress bandwidth | ~35–50 MB/s |
| With replication factor 3 | ~105–150 MB/s cluster-wide write |
| Peak/burst multiplier (rush hour, batch backfills) | 2–3x sustained → design for ~100–150k events/sec burst |

Every sizing decision below is built to absorb the burst multiplier, not
just the steady-state average — a pipeline sized exactly to the average
falls over the first time it matters.

## 1. Ingestion layer (producers)

- Replace the single Python script with a **stateless producer fleet**
  behind an internal load balancer (or, more commonly, many independent
  data-source connectors — e.g. Kafka Connect source connectors, or an
  ingestion API that fronts multiple upstream systems). Deploy as a
  Kubernetes `Deployment` with a `HorizontalPodAutoscaler` on CPU or a
  custom metric (producer send-queue depth).
- Producer-side tuning that matters at this scale: `acks=all` +
  `enable.idempotence=true` (already in this repo's producer) stays
  correct; increase `batch.size` (32–64 KB) and `linger.ms` (10–20ms) to
  trade a small amount of latency for much higher throughput per producer
  instance; use `zstd` compression (better ratio than snappy at this
  volume, worth the extra CPU).
- Partition key stays `pickup_location_id` (or a composite key) so
  per-zone ordering and downstream stateful aggregation semantics are
  preserved even at higher partition counts.

## 2. Message broker: managed Kafka, multi-AZ

**Partition sizing.** A well-tuned broker sustains roughly 5–10 MB/s of
write throughput per partition before latency degrades. Target the low end
for headroom:

```
partitions_needed = burst_throughput_MB_s / per_partition_capacity_MB_s
                   ≈ 150 MB/s / 5 MB/s ≈ 30 partitions (bare minimum)
```

In practice, provision well above the bare minimum — partition count also
determines maximum consumer parallelism (one consumer thread per partition
per consumer group) and needs headroom for future throughput growth and for
skewed keys (some pickup zones are far busier than others). **Target 60–96
partitions** for `taxi-trips-stream` in production: enough for a
Flink/Spark job to scale to 60–96 parallel tasks, and enough per-partition
slack that a single busy zone doesn't saturate its partition.

- **Platform**: Amazon MSK, Confluent Cloud, or Redpanda Cloud — avoid
  self-hosting Kafka/Zookeeper/KRaft on raw EC2 unless you have a
  dedicated platform team; the operational burden (rolling upgrades,
  disk/ISR management, security patching) isn't worth it below a certain
  scale.
- **Broker sizing**: 6+ brokers (`kafka.m5.2xlarge` class or equivalent —
  8 vCPU, 32 GB RAM, provisioned IOPS SSD), spread across 3 Availability
  Zones, 2 per AZ minimum.
- **Replication**: `replication.factor=3`, `min.insync.replicas=2` (as in
  this repo) — tolerates one broker or one AZ outage without data loss or
  a producer-visible outage.
- **Retention**: size log retention (`retention.ms` / `retention.bytes`)
  to your reprocessing window — e.g. 3–7 days — since at 150 MB/s that is
  multiple TB of broker-local storage per day before compaction/tiered
  storage; use Kafka's tiered storage (MSK, Confluent) to offload older
  segments to S3 rather than scaling broker disks indefinitely.
- **Security**: TLS in transit, SASL/SCRAM or IAM-based auth, private VPC
  with security groups scoping broker access to known producer/consumer
  subnets only.

## 3. Streaming ETL: autoscaled, exactly-once, checkpointed to object storage

The local job (PySpark Structured Streaming with `foreachBatch` JDBC
sinks) is a fine correctness reference but not the production shape at this
volume — JDBC row-by-row batch writes and a single driver process become
the bottleneck well before 50k events/sec.

- **Platform choice**:
  - **Apache Flink** (on EKS/Kubernetes via the Flink Kubernetes Operator,
    or Amazon Managed Service for Apache Flink) — the stronger choice at
    this scale: true streaming (not micro-batch), lower and more
    predictable latency, mature exactly-once sinks, RocksDB state backend
    for large windowed aggregation state.
  - **Spark Structured Streaming on EMR/Databricks** — a reasonable
    alternative if the team already standardizes on Spark; use
    EMR's/Databricks' autoscaling clusters rather than a fixed-size one.
- **Parallelism**: size task/executor parallelism to roughly match (or
  slightly exceed) the partition count — e.g. 60–96 partitions →
  60–96 parallel consuming tasks — so no partition is left waiting for a
  free consumer slot.
- **Checkpointing**: to S3 (or GCS/ADLS), not local/EBS disk — durable
  across node loss, and required for the autoscaler to safely add/remove
  task managers without losing state.
- **Windowing semantics carry over unchanged**: the same 10-minute
  sliding/5-minute-slide window with a watermark bounds late data; at
  higher volume, tune the watermark delay against your actual observed
  event-time skew rather than guessing.
- **Sink**: replace per-batch JDBC writes with either (a) ClickHouse's
  native **Kafka table engine** consuming directly from the topic and
  materializing into `raw_trips` via a materialized view — removing Spark
  entirely from the raw-ingestion path and only using Flink/Spark for the
  windowed aggregation — or (b) a high-throughput native ClickHouse client
  (async inserts, batched, using the native protocol on :9000 rather than
  HTTP/JDBC).
- **Autoscaling triggers**: consumer lag (the same `taxi_spark_estimated_consumer_lag_records`-style
  metric, generalized) crossing a threshold for N minutes; task manager
  CPU/backpressure metrics (Flink exposes backpressure natively).

## 4. Storage: sharded ClickHouse (or a managed cloud OLAP alternative)

**A note on the storage engine swap**: the local demo now runs plain
PostgreSQL (simpler to run locally, and `INSERT ... ON CONFLICT` gives
straightforward, immediately-consistent upserts without ClickHouse's
`FINAL`/`argMax` read patterns). At 50,000 events/sec sustained, though,
stock Postgres is not the right engine for the *raw* append-only table —
row-based MVCC storage, WAL write amplification, and vacuum overhead all
work against you at this ingest rate, even with read replicas and
partitioning. Two honest paths forward:
- **Migrate the raw/analytical table to ClickHouse** (as detailed below)
  while keeping Postgres, if useful, purely as an operational/metadata
  store — this is the recommended path at this volume.
- **Stay on Postgres but add a columnar/time-series layer**: Citus
  (distributed Postgres, native sharding) or TimescaleDB (hypertables,
  columnar compression) can take stock Postgres meaningfully further than
  vanilla row storage, and keep the `ON CONFLICT` upsert semantics
  unchanged — a reasonable middle ground if the team wants to avoid
  operating a second database engine, at the cost of not matching
  purpose-built OLAP performance at the high end.

The `zone_window_agg` upsert table is smaller and lower-throughput than the
raw firehose (one row per zone per window, not one row per event), so it can
reasonably stay on Postgres (or Citus/TimescaleDB) even if the raw table
moves to ClickHouse — the sizing math below focuses on the raw path, which
is where the volume actually is.

- **ClickHouse Cloud, or self-managed sharded + replicated cluster**:
  a `Distributed` table over N shards (e.g. 4–8 shards), 2x replication
  per shard. Raw events partitioned by day as today; the
  `ReplacingMergeTree` upsert pattern for windowed aggregations is
  unchanged in design — it's the same correctness mechanism, just now
  spread across shards keyed so that a given `(window_start,
  pu_location_id)` always routes to the same shard (consistent hashing on
  `pu_location_id`).
- **Alternative managed OLAP targets** if the team prefers a fully
  managed data warehouse over operating ClickHouse: **BigQuery**
  (streaming inserts), **Snowflake** (Snowpipe Streaming), or **Redshift**
  (via Kinesis Firehose). Trade-off: typically higher per-row ingest cost
  and higher query latency for point look-ups than ClickHouse, in exchange
  for zero infrastructure ops.
- **Cold storage / archive**: tier raw data older than the hot retention
  window out to S3 in Parquet (via ClickHouse's S3 table function or a
  scheduled export), both for cost and as the durable source of truth for
  reprocessing/backfills.

## 5. Monitoring & alerting at scale

- **Amazon Managed Prometheus** or **Grafana Cloud** instead of
  self-hosted Prometheus/Grafana containers — handles long-term retention
  and HA scraping without you operating it.
- Same metric surface as the local stack, generalized:
  - Kafka: brokers up, under-replicated partitions, ISR shrink rate, disk
    usage per broker.
  - ETL: consumer lag (true lag, not just committed-offset lag),
    checkpoint duration, backpressure (Flink) / batch duration (Spark),
    records/sec in vs. out.
  - Storage: ClickHouse merge queue depth, insert latency, disk usage per
    shard, replication queue length.
- **Alerting** (Alertmanager → PagerDuty/Slack): page on sustained
  consumer lag growth (processing falling behind ingestion), any
  under-replicated partition lasting more than a few minutes, ClickHouse
  merge backlog growth, and producer error-rate spikes.

## 6. Infrastructure-as-code & deployment

- **Terraform** modules per layer: VPC/networking, MSK (or Confluent Cloud
  provider), EKS (for Flink/producers), ClickHouse Cloud (or a ClickHouse
  Kubernetes operator), managed Prometheus/Grafana.
- **CI/CD**: build/test the streaming job and producer images; deploy via
  GitHub Actions or similar with canary/blue-green rollout for the
  streaming job specifically (a bad deploy that stalls consumption is the
  single most damaging failure mode — roll out to a fraction of task
  managers first, watch lag, then complete the rollout).
- **Secrets**: broker credentials, ClickHouse credentials, and any API
  keys in AWS Secrets Manager / HashiCorp Vault, injected at runtime — not
  baked into images or compose files (the local `docker-compose.yml`'s
  plaintext Postgres password is a local-dev convenience only).

## 7. Failure handling & multi-AZ / DR

- Kafka brokers and Flink/Spark task managers spread across 3 AZs;
  ClickHouse shards' replicas placed in different AZs from their primary.
- RPO/RTO targets: with RF=3 Kafka + checkpointed streaming state in S3 +
  replicated ClickHouse shards, a single-AZ failure should be a
  non-event (RPO ≈ 0, RTO ≈ minutes for the orchestrator to reschedule
  pods). Cross-region DR (for a full-region outage) requires either
  MirrorMaker 2 / Confluent Replicator for Kafka cross-region replication,
  and periodic ClickHouse backups or cross-region replicas — decide based
  on actual business RPO/RTO requirements, since cross-region streaming
  replication adds real cost and complexity.

## Summary: what actually changes at each layer

| Layer | Local (this repo) | Production @ 50k evt/s |
|---|---|---|
| Kafka | 3 self-managed brokers, 6 partitions | 6+ managed brokers across 3 AZs, 60-96 partitions, tiered storage |
| Producer | 1 Python process | Autoscaled stateless fleet behind an ingestion API |
| ETL | 1 Spark driver, JDBC sink | Autoscaled Flink (or Spark) cluster, native/batched sink, S3 checkpoints |
| Storage | 1 Postgres node | Sharded + replicated ClickHouse cluster (or Citus/TimescaleDB, or managed OLAP) |
| Monitoring | Prometheus/Grafana containers | Managed Prometheus/Grafana Cloud + Alertmanager paging |
| Deployment | `docker compose up` | Terraform + CI/CD with canary rollout for the streaming job |
