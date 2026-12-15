CREATE DATABASE IF NOT EXISTS siem;

CREATE TABLE IF NOT EXISTS siem.events
(
    event_id String,
    dataset LowCardinality(String),
    event_type LowCardinality(String),
    event_time Nullable(DateTime64(3, 'UTC')),
    event_time_offset_s Nullable(UInt64),
    source_host LowCardinality(String),
    destination_host LowCardinality(String),
    attributes_json String,
    raw_event String,
    collected_at DateTime64(3, 'UTC'),
    stored_at DateTime64(3, 'UTC') MATERIALIZED now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(stored_at)
ORDER BY (stored_at, event_id);
