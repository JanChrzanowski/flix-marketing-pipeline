-- Operational metadata: audit results and one row per pipeline run.

CREATE TABLE IF NOT EXISTS meta_audit_check_results (
    run_id TEXT NOT NULL,
    check_name TEXT NOT NULL,
    severity TEXT NOT NULL,
    failing_rows INTEGER NOT NULL,
    passed INTEGER NOT NULL,
    checked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (run_id, check_name)
);

CREATE TABLE IF NOT EXISTS meta_pipeline_runs (
    run_id TEXT PRIMARY KEY,
    env TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    status TEXT NOT NULL,
    rows_published INTEGER NOT NULL,
    rows_quarantined INTEGER NOT NULL,
    spend_eur_micros INTEGER NOT NULL,
    failed_checks TEXT NOT NULL,
    warnings TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
