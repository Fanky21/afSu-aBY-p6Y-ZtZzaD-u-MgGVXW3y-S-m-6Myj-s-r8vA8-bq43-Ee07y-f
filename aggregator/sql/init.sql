-- Initialize database schema for Pub-Sub Log Aggregator
-- This script runs automatically when PostgreSQL container starts

-- Events table - stores unique processed events
CREATE TABLE IF NOT EXISTS events (
    id SERIAL PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    event_id VARCHAR(255) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    source VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    -- Unique constraint for deduplication (topic, event_id)
    CONSTRAINT unique_topic_event UNIQUE (topic, event_id)
);

-- Processed events table - tracks which events have been processed (for dedup)
CREATE TABLE IF NOT EXISTS processed_events (
    id SERIAL PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    event_id VARCHAR(255) NOT NULL,
    processed_at TIMESTAMPTZ DEFAULT NOW(),
    worker_id VARCHAR(50),
    -- Unique constraint prevents double-processing
    CONSTRAINT unique_processed UNIQUE (topic, event_id)
);

-- Statistics table - atomic counters for metrics
CREATE TABLE IF NOT EXISTS stats (
    id INTEGER PRIMARY KEY DEFAULT 1,
    received BIGINT DEFAULT 0,
    unique_processed BIGINT DEFAULT 0,
    duplicate_dropped BIGINT DEFAULT 0,
    started_at TIMESTAMPTZ DEFAULT NOW(),
    CONSTRAINT single_stats_row CHECK (id = 1)
);

-- Insert initial stats row
INSERT INTO stats (id, received, unique_processed, duplicate_dropped, started_at)
VALUES (1, 0, 0, 0, NOW())
ON CONFLICT (id) DO NOTHING;

-- Indexes for query optimization
CREATE INDEX IF NOT EXISTS idx_events_topic ON events(topic);
CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp);
CREATE INDEX IF NOT EXISTS idx_events_source ON events(source);
CREATE INDEX IF NOT EXISTS idx_processed_topic_event ON processed_events(topic, event_id);

-- Audit log table (optional but recommended)
CREATE TABLE IF NOT EXISTS audit_log (
    id SERIAL PRIMARY KEY,
    action VARCHAR(50) NOT NULL,
    topic VARCHAR(255),
    event_id VARCHAR(255),
    worker_id VARCHAR(50),
    details JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_log(created_at);
