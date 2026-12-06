CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS etl.batches (
    batch_id TEXT PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    source TEXT NOT NULL,
    request_params JSONB NOT NULL DEFAULT '{}',
    input_sha256 TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'raw'
        CHECK (status IN ('raw', 'rejected', 'processing', 'completed')),
    row_count INTEGER NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    error TEXT,
    metrics JSONB
);
ALTER TABLE etl.batches ADD COLUMN IF NOT EXISTS request_params JSONB NOT NULL DEFAULT '{}';
-- A failed publication must be finished before another batch can publish.
CREATE UNIQUE INDEX IF NOT EXISTS one_processing_batch
    ON etl.batches ((1)) WHERE status = 'processing';

CREATE TABLE IF NOT EXISTS raw.image_batches (
    batch_id TEXT NOT NULL REFERENCES etl.batches(batch_id),
    page_number INTEGER NOT NULL,
    payload JSONB NOT NULL,
    PRIMARY KEY (batch_id, page_number)
);

CREATE TABLE IF NOT EXISTS etl.batch_attempts (
    run_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES etl.batches(batch_id),
    finished_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    metrics JSONB NOT NULL
);
