-- Gold layer: Write-Audit-Publish. Rows are written to _staging, audited, then moved to
-- gold_daily_spend (published) or gold_daily_spend_quarantine (failed blocking checks).
-- Grain of every *_daily_spend table: spend_date x country x brand x channel.

CREATE TABLE IF NOT EXISTS gold_daily_spend_staging (
    run_id TEXT NOT NULL,
    spend_date TEXT NOT NULL,
    country TEXT NOT NULL,
    brand TEXT NOT NULL,
    channel TEXT NOT NULL,
    spend_eur_micros INTEGER,
    campaign_count INTEGER NOT NULL,
    PRIMARY KEY (run_id, spend_date, country, brand, channel)
);

CREATE TABLE IF NOT EXISTS gold_daily_spend (
    spend_date TEXT NOT NULL,
    country TEXT NOT NULL,
    brand TEXT NOT NULL,
    channel TEXT NOT NULL,
    spend_eur REAL NOT NULL,
    spend_eur_micros INTEGER NOT NULL,
    campaign_count INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (spend_date, country, brand, channel)
);

CREATE TABLE IF NOT EXISTS gold_daily_spend_quarantine (
    run_id TEXT NOT NULL,
    spend_date TEXT NOT NULL,
    country TEXT NOT NULL,
    brand TEXT NOT NULL,
    channel TEXT NOT NULL,
    spend_eur_micros INTEGER,
    campaign_count INTEGER NOT NULL,
    failed_checks TEXT NOT NULL,
    PRIMARY KEY (run_id, spend_date, country, brand, channel)
);
