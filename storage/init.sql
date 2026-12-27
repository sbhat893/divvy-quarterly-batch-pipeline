-- Initialize Stage 1 PostgreSQL schema for governance audit logs and quarterly ML features

-- Track lineage, checksums, row counts, and execution status per batch
CREATE TABLE IF NOT EXISTS governance_audit_log (
    batch_id VARCHAR(32) PRIMARY KEY,
    stage VARCHAR(32) NOT NULL,
    source_url TEXT,
    file_sha256 VARCHAR(64),
    raw_row_count BIGINT DEFAULT 0,
    rejected_row_count BIGINT DEFAULT 0,
    output_row_count BIGINT DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    error_message TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Store aggregated quarterly ML features per location and time bucket
CREATE TABLE IF NOT EXISTS quarterly_ml_features (
    quarter VARCHAR(16) NOT NULL,
    location_id VARCHAR(64) NOT NULL,
    location_type VARCHAR(16) NOT NULL CHECK (location_type IN ('STATION', 'DOCKLESS')),
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    hour_of_day SMALLINT NOT NULL CHECK (hour_of_day BETWEEN 0 AND 23),
    total_rides INTEGER NOT NULL,
    avg_duration_min DOUBLE PRECISION NOT NULL,
    avg_distance_km DOUBLE PRECISION NOT NULL,
    electric_bike_ratio DOUBLE PRECISION NOT NULL,
    member_ratio DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (quarter, location_id, location_type, day_of_week, hour_of_day)
);

-- Speed up API lookups filtered by quarter and location
CREATE INDEX IF NOT EXISTS idx_quarterly_ml_features_quarter
    ON quarterly_ml_features (quarter, location_id);
