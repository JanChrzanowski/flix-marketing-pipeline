-- block: more than one row per campaign-day means a join fanned out (e.g. overlapping FX intervals).

SELECT COUNT(*) AS failing_rows
FROM (
    SELECT
        spend_date,
        account_id,
        campaign_id
    FROM silver_campaign_spend_eur
    WHERE spend_date BETWEEN :window_start AND :window_end
    GROUP BY spend_date, account_id, campaign_id
    HAVING COUNT(*) > 1
) AS duplicates;
