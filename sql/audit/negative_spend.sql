-- block: Google Ads cost cannot be negative.

SELECT COUNT(*) AS failing_rows
FROM silver_campaign_spend_eur
WHERE
    spend_date BETWEEN :window_start AND :window_end
    AND cost_micros < 0;
