DROP TABLE IF EXISTS scoreboard CASCADE;
DROP TABLE IF EXISTS quarantine CASCADE;
DROP TABLE IF EXISTS processed_batches CASCADE;
DROP TABLE IF EXISTS raw_events CASCADE;

CREATE TABLE raw_events (
    event_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    session_id TEXT,
    customer_id TEXT,
    product_id INTEGER,
    category TEXT NOT NULL,
    event_type TEXT NOT NULL,
    quantity INTEGER,
    unit_price NUMERIC(12,2),
    currency TEXT,
    device TEXT,
    city TEXT,
    source_file TEXT NOT NULL,
    landing_time TIMESTAMPTZ,
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX raw_events_event_time_idx ON raw_events (event_time);
CREATE INDEX raw_events_category_type_time_idx
    ON raw_events (category, event_type, event_time);

CREATE TABLE quarantine (
    quarantine_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    raw_text TEXT NOT NULL,
    source_file TEXT NOT NULL,
    reason TEXT NOT NULL,
    landing_time TIMESTAMPTZ,
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX quarantine_reason_idx ON quarantine (reason);
CREATE INDEX quarantine_source_file_idx ON quarantine (source_file);

CREATE TABLE processed_batches (
    run_id TEXT NOT NULL,
    batch_id BIGINT NOT NULL,
    batch_file TEXT NOT NULL,
    landed_at TIMESTAMPTZ,
    queryable_at TIMESTAMPTZ NOT NULL,
    raw_lines BIGINT NOT NULL,
    valid_rows BIGINT NOT NULL,
    quarantine_rows BIGINT NOT NULL,
    duplicate_rows BIGINT NOT NULL,
    PRIMARY KEY (run_id, batch_id)
);

CREATE TABLE scoreboard (
    category TEXT NOT NULL,
    event_type TEXT NOT NULL,
    minute_start TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count >= 0),
    purchase_revenue NUMERIC(18,2) NOT NULL DEFAULT 0,
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (category, event_type, minute_start)
);

CREATE INDEX scoreboard_freshness_idx
    ON scoreboard (minute_start DESC);

CREATE OR REPLACE VIEW quarantine_health AS
SELECT
    date_trunc('minute', COALESCE(landing_time, ingest_time)) AS minute_start,
    split_part(reason, ':', 1) AS reason_class,
    reason,
    count(*) AS quarantine_count,
    count(DISTINCT source_file) AS affected_files,
    max(ingest_time) AS latest_ingest_time
FROM quarantine
GROUP BY
    date_trunc('minute', COALESCE(landing_time, ingest_time)),
    split_part(reason, ':', 1),
    reason;
