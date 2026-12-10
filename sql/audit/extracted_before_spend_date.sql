-- warn: the extraction timestamp is earlier than the day the spend belongs to (D-006).

SELECT COUNT(*) AS failing_rows
FROM silver_costs
WHERE
    spend_date BETWEEN :window_start AND :window_end
    AND DATE(extracted_at) < spend_date;
