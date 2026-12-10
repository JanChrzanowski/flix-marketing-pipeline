-- block: a cost row without an exchange rate would be missing from the EUR totals.

SELECT COUNT(*) AS failing_rows
FROM silver_campaign_spend_eur
WHERE
    spend_date BETWEEN :window_start AND :window_end
    AND cost_eur_micros IS NULL;
