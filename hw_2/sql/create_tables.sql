CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS raw.posts (
    batch_id TEXT NOT NULL,
    post_id INTEGER NOT NULL,
    payload JSONB NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (batch_id, post_id)
);

CREATE TABLE IF NOT EXISTS ods.posts (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    source_batch_id TEXT NOT NULL
);

CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS etl.processed_batches (
    batch_id TEXT PRIMARY KEY,
    row_count INTEGER NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
