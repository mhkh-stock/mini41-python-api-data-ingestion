-- Mini #41 - API ingestion schema (SQLite). SAMPLE data only.
-- orders: current-state table, one row per order_id (idempotent upsert target)
-- ingestion_runs: one row per pipeline run (the run log)
-- dead_letter: quarantined bad records, deduplicated on replay
-- ingestion_state: key/value, holds the incremental watermark

CREATE TABLE IF NOT EXISTS orders (
    order_id     TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL,
    order_date   TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('pending','paid','shipped','delivered','cancelled')),
    region       TEXT NOT NULL,
    channel      TEXT NOT NULL,
    amount_pkr   REAL NOT NULL CHECK (amount_pkr > 0),
    currency     TEXT NOT NULL DEFAULT 'PKR',
    updated_at   TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    first_seen_run INTEGER NOT NULL,
    last_seen_run  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    run_label     TEXT NOT NULL,
    mode          TEXT NOT NULL CHECK (mode IN ('full','incremental','replay')),
    since_watermark TEXT,
    new_watermark   TEXT,
    records_served  INTEGER NOT NULL,
    inserted      INTEGER NOT NULL,
    updated       INTEGER NOT NULL,
    unchanged     INTEGER NOT NULL,
    quarantined   INTEGER NOT NULL,
    http_attempts INTEGER NOT NULL,
    retries       INTEGER NOT NULL,
    status        TEXT NOT NULL DEFAULT 'success'
);

CREATE TABLE IF NOT EXISTS dead_letter (
    dlq_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id     TEXT,
    reason       TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    first_seen_run INTEGER NOT NULL,
    times_seen   INTEGER NOT NULL DEFAULT 1,
    UNIQUE (payload_hash, reason)
);

CREATE TABLE IF NOT EXISTS ingestion_state (
    key   TEXT PRIMARY KEY,
    value TEXT
);
