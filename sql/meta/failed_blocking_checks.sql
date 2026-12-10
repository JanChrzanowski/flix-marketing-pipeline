SELECT COALESCE(GROUP_CONCAT(check_name, ','), '') AS failed_checks
FROM meta_audit_check_results
WHERE run_id = :run_id AND passed = 0 AND severity = 'block';
