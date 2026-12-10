-- warn: account domain missing from seeds/domain_country.csv; spend is published as UNMAPPED.

SELECT COUNT(*) AS failing_rows
FROM silver_campaign_spend_eur
WHERE
    spend_date BETWEEN :window_start AND :window_end
    AND country = 'UNMAPPED';
