SELECT
    (
        SELECT COUNT(*) FROM gold_daily_spend
        WHERE run_id = :run_id
    ) AS rows_published,
    (
        SELECT COUNT(*) FROM gold_daily_spend_quarantine
        WHERE run_id = :run_id
    ) AS rows_quarantined,
    (
        SELECT COALESCE(SUM(spend_eur_micros), 0) FROM gold_daily_spend
        WHERE run_id = :run_id
    ) AS spend_eur_micros,
    (
        SELECT COALESCE(GROUP_CONCAT(check_name, ','), '') FROM meta_audit_check_results
        WHERE run_id = :run_id AND passed = 0 AND severity = 'block'
    ) AS failed_checks,
    (
        SELECT COALESCE(GROUP_CONCAT(check_name, ','), '') FROM meta_audit_check_results
        WHERE run_id = :run_id AND passed = 0 AND severity = 'warn'
    ) AS warnings;
