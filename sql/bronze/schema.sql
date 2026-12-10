-- Bronze layer: source files exactly as received (all TEXT), append-only, one batch per distinct file.

CREATE TABLE IF NOT EXISTS bronze_load_batches (
    batch_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    file_name TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    loaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (source, file_sha256)
);

CREATE TABLE IF NOT EXISTS bronze_costs (
    batch_seq INTEGER NOT NULL REFERENCES bronze_load_batches (batch_seq),
    source_row INTEGER NOT NULL,
    segments_date TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    customer_descriptive_name TEXT,
    campaign_id TEXT NOT NULL,
    campaign_name TEXT,
    last_extracted_at TEXT NOT NULL,
    metrics_cost_micros TEXT NOT NULL,
    PRIMARY KEY (batch_seq, source_row)
);

CREATE TABLE IF NOT EXISTS bronze_exchange_rates (
    batch_seq INTEGER NOT NULL REFERENCES bronze_load_batches (batch_seq),
    source_row INTEGER NOT NULL,
    currency TEXT NOT NULL,
    base TEXT NOT NULL,
    valid_from TEXT NOT NULL,
    valid_to TEXT NOT NULL,
    rate TEXT NOT NULL,
    PRIMARY KEY (batch_seq, source_row)
);

CREATE TABLE IF NOT EXISTS bronze_account_info (
    batch_seq INTEGER NOT NULL REFERENCES bronze_load_batches (batch_seq),
    source_row INTEGER NOT NULL,
    account_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    channel_type TEXT,
    ad_platform TEXT,
    brand TEXT,
    campaign_objective TEXT,
    domain TEXT,
    language TEXT,
    PRIMARY KEY (batch_seq, source_row)
);
