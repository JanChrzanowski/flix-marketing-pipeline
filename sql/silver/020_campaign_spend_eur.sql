-- Grain: spend_date x account_id x campaign_id, enriched and converted to EUR.
-- LEFT JOINs keep every cost row; missing matches surface as NULL / UNKNOWN / UNMAPPED
-- and are caught by the audit checks instead of being silently dropped (D-004).
-- FX rate: the interval containing 12:00 UTC of the spend date (D-003).

DROP VIEW IF EXISTS silver_campaign_spend_eur;

CREATE VIEW silver_campaign_spend_eur AS
WITH enriched AS (
    SELECT
        costs.spend_date,
        costs.account_id,
        costs.campaign_id,
        costs.campaign_name,
        costs.extracted_at,
        costs.cost_micros,
        accounts.currency,
        accounts.account_id IS NOT NULL AS has_account,
        COALESCE(accounts.brand, 'UNKNOWN') AS brand,
        COALESCE(accounts.channel, 'UNKNOWN') AS channel,
        COALESCE(domains.country_code, 'UNMAPPED') AS country,
        CASE WHEN accounts.currency = 'EUR' THEN 1.0 ELSE rates.rate END AS fx_rate
    FROM silver_costs AS costs
    LEFT JOIN silver_account_info AS accounts
        ON costs.account_id = accounts.account_id
    LEFT JOIN seed_domain_country AS domains
        ON accounts.domain = domains.domain
    LEFT JOIN silver_exchange_rates AS rates
        ON
            accounts.currency = rates.currency
            AND rates.base_currency = 'EUR'
            AND costs.spend_date || ' 12:00:00' >= rates.valid_from_utc
            AND costs.spend_date || ' 12:00:00' < rates.valid_to_utc
)

SELECT
    spend_date,
    account_id,
    campaign_id,
    campaign_name,
    extracted_at,
    has_account,
    currency,
    brand,
    channel,
    country,
    cost_micros,
    fx_rate,
    CAST(ROUND(cost_micros / fx_rate) AS INTEGER) AS cost_eur_micros
FROM enriched;
