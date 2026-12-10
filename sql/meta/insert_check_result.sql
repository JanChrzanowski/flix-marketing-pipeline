INSERT INTO meta_audit_check_results (run_id, check_name, severity, failing_rows, passed)
VALUES (:run_id, :check_name, :severity, :failing_rows, :passed);
