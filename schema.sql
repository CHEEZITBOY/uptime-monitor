-- Enable TimescaleDB
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Main time-series table
CREATE TABLE IF NOT EXISTS url_checks (
    time        TIMESTAMPTZ NOT NULL,
    url         TEXT NOT NULL,
    status_code INTEGER,
    latency_ms  REAL,
    error       TEXT
);

-- Convert to hypertable (partitioned by time)
SELECT create_hypertable('url_checks', 'time', if_not_exists => TRUE);

-- Index for per-URL queries
CREATE INDEX IF NOT EXISTS idx_url_checks_url_time
    ON url_checks (url, time DESC);

-- Continuous aggregate: hourly uptime and latency averages
CREATE MATERIALIZED VIEW IF NOT EXISTS url_hourly
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 hour', time)                                          AS bucket,
    url,
    COUNT(*)                                                             AS total_checks,
    AVG(latency_ms)                                                      AS avg_latency_ms,
    SUM(CASE WHEN status_code BETWEEN 200 AND 399 THEN 1 ELSE 0 END)::float
        / NULLIF(COUNT(*), 0)                                            AS uptime_pct
FROM url_checks
GROUP BY bucket, url
WITH NO DATA;

-- Refresh policy: keep the aggregate up to date automatically
SELECT add_continuous_aggregate_policy('url_hourly',
    start_offset => INTERVAL '3 hours',
    end_offset   => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists => TRUE
);

-- URL registry table for dynamic URL management
CREATE TABLE IF NOT EXISTS monitored_urls (
    url         TEXT PRIMARY KEY,
    added_at    TIMESTAMPTZ DEFAULT now(),
    active      BOOLEAN DEFAULT TRUE
);
