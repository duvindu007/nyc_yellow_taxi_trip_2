-- Executed automatically on first Postgres container start via
-- /docker-entrypoint-initdb.d/init.sql

-- ---------------------------------------------------------------------
-- Raw analytical table: every event from the Kafka topic, written
-- append-only by the streaming job.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw_trips (
    id                 BIGSERIAL PRIMARY KEY,
    pickup_datetime    TIMESTAMP NOT NULL,
    dropoff_datetime   TIMESTAMP,
    passenger_count    INTEGER,
    trip_distance      DOUBLE PRECISION,
    pu_location_id     INTEGER NOT NULL DEFAULT -1,
    do_location_id     INTEGER,
    payment_type       INTEGER,
    fare_amount        DOUBLE PRECISION,
    tip_amount         DOUBLE PRECISION,
    total_amount       DOUBLE PRECISION,
    vendor_id          INTEGER,
    ingested_at        TIMESTAMP,
    processed_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_raw_trips_pickup_datetime ON raw_trips (pickup_datetime);
CREATE INDEX IF NOT EXISTS idx_raw_trips_pu_location ON raw_trips (pu_location_id);

-- At real volume, consider converting this to a partitioned table
-- (PARTITION BY RANGE (pickup_datetime), one partition per day/week) so old
-- partitions can be dropped cheaply instead of run as a DELETE.

-- ---------------------------------------------------------------------
-- Sliding-window aggregation table, upserted by the streaming job via
-- INSERT ... ON CONFLICT (window_start, pu_location_id) DO UPDATE.
-- Unlike ClickHouse's ReplacingMergeTree (which dedups lazily on
-- background merge), Postgres applies the upsert immediately and
-- transactionally — a read right after a write always sees the latest
-- version, no FINAL / argMax pattern needed.
--
-- The `version` column plus the `WHERE EXCLUDED.version >= ...` guard in
-- the application's upsert statement protects against an out-of-order
-- micro-batch clobbering a newer result with a stale one.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS zone_window_agg (
    window_start         TIMESTAMP NOT NULL,
    window_end            TIMESTAMP NOT NULL,
    pu_location_id         INTEGER NOT NULL,
    trip_count             BIGINT NOT NULL,
    avg_trip_distance      DOUBLE PRECISION,
    avg_fare               DOUBLE PRECISION,
    total_revenue           DOUBLE PRECISION,
    updated_at              TIMESTAMP NOT NULL DEFAULT now(),
    version                 BIGINT NOT NULL,
    PRIMARY KEY (window_start, pu_location_id)
);

CREATE INDEX IF NOT EXISTS idx_zone_window_agg_window_start ON zone_window_agg (window_start DESC);
