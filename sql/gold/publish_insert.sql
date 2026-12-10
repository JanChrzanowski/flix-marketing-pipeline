INSERT INTO
    gold_daily_spend (
        spend_date, country, brand, channel, spend_eur, spend_eur_micros, campaign_count, run_id
    )
SELECT
    spend_date,
    country,
    brand,
    channel,
    ROUND(spend_eur_micros / 1000000.0, 2) AS spend_eur,
    spend_eur_micros,
    campaign_count,
    run_id
FROM gold_daily_spend_staging
WHERE run_id = :run_id;
