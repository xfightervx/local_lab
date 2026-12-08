-- Must run inside ANALYTICS_DB: streaming_job.py writes here and
-- batch_transform.py (io_hepler.readFromDb) reads from it.
CREATE SCHEMA IF NOT EXISTS stg;

-- Columns mirror spark/streaming/app/schema.py + the "treated" flag
-- added in streaming_job.write_to_postgres.
CREATE TABLE IF NOT EXISTS stg.rides_stream (
    ride_id               TEXT PRIMARY KEY,           -- sha1 hex from the producer
    event_time            TIMESTAMP NOT NULL,
    payment_type          INTEGER,                    -- NULL when "unknown"
    congestion_surcharge  DOUBLE PRECISION,
    improvement_surcharge DOUBLE PRECISION,
    ingest_time           TIMESTAMP NOT NULL,
    dropoff_time          TIMESTAMP NOT NULL,
    pickup_zone           VARCHAR(256),
    dropoff_zone          VARCHAR(256),
    distance_km           DOUBLE PRECISION,
    fare_usd              DOUBLE PRECISION,
    treated               BOOLEAN NOT NULL DEFAULT FALSE
);

-- ride_id is already indexed by the primary key.

-- Batch job: MIN(event_time) over untreated rows, then a 1-day range scan.
CREATE INDEX IF NOT EXISTS idx_rides_stream_untreated_event_time
    ON stg.rides_stream (event_time)
    WHERE treated = FALSE;

CREATE INDEX IF NOT EXISTS idx_rides_stream_event_time
    ON stg.rides_stream (event_time);
