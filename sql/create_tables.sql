CREATE DATABASE IF NOT EXISTS quakestream;

CREATE TABLE IF NOT EXISTS quakestream.earthquake_events
(
    event_id String,
    magnitude Nullable(Float64),
    place Nullable(String),
    event_time DateTime64(3, 'UTC'),
    updated_time_ms UInt64,
    longitude Float64,
    latitude Float64,
    depth_km Float64,
    continent LowCardinality(String),
    event_url Nullable(String),
    status Nullable(String),
    event_type Nullable(String),
    source LowCardinality(String),
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_time_ms)
PARTITION BY toYYYYMM(event_time)
ORDER BY event_id;
