-- block: a cost row whose account is missing from account_info has no brand, channel or country.

SELECT COUNT(*) AS failing_rows
FROM silver_campaign_spend_eur
WHERE
    spend_date BETWEEN :window_start AND :window_end
    AND NOT has_account;
