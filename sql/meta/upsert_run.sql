INSERT INTO
    meta_pipeline_runs (
        run_id, env, window_start, window_end, status,
        rows_published, rows_quarantined, spend_eur_micros, failed_checks, warnings
    )
VALUES (
    :run_id, :env, :window_start, :window_end, :status,
    :rows_published, :rows_quarantined, :spend_eur_micros, :failed_checks, :warnings
)
ON CONFLICT (run_id) DO UPDATE SET
    env = excluded.env,
    window_start = excluded.window_start,
    window_end = excluded.window_end,
    status = excluded.status,
    rows_published = excluded.rows_published,
    rows_quarantined = excluded.rows_quarantined,
    spend_eur_micros = excluded.spend_eur_micros,
    failed_checks = excluded.failed_checks,
    warnings = excluded.warnings,
    recorded_at = CURRENT_TIMESTAMP;
