-- warn: no spend at all in the window, usually a late or missing source file.

SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS failing_rows
FROM gold_daily_spend_staging
WHERE run_id = :run_id;
