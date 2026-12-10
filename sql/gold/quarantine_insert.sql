INSERT INTO
    gold_daily_spend_quarantine (
        run_id, spend_date, country, brand, channel, spend_eur_micros, campaign_count, failed_checks
    )
SELECT
    run_id,
    spend_date,
    country,
    brand,
    channel,
    spend_eur_micros,
    campaign_count,
    :failed_checks
FROM gold_daily_spend_staging
WHERE run_id = :run_id;
