SELECT
    COUNT(*) AS row_count,
    COALESCE(SUM(spend_eur_micros), 0) AS spend_eur_micros
FROM gold_daily_spend_staging
WHERE run_id = :run_id;
