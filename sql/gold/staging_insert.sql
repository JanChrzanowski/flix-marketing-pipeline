-- Write step: aggregate the silver campaign spend of the window to the gold grain.

INSERT INTO
    gold_daily_spend_staging (
        run_id, spend_date, country, brand, channel, spend_eur_micros, campaign_count
    )
SELECT
    :run_id,
    spend_date,
    country,
    brand,
    channel,
    SUM(cost_eur_micros) AS spend_eur_micros,
    COUNT(*) AS campaign_count
FROM silver_campaign_spend_eur
WHERE spend_date BETWEEN :window_start AND :window_end
GROUP BY spend_date, country, brand, channel;
