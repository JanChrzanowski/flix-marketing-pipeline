-- Grain: spend_date x account_id x campaign_id.
-- Latest extraction wins; ties on extracted_at go to the highest cost, then campaign_name (D-001).

DROP VIEW IF EXISTS silver_costs;

CREATE VIEW silver_costs AS
WITH typed AS (
    SELECT
        customer_id AS account_id,
        campaign_id,
        campaign_name,
        CAST(metrics_cost_micros AS INTEGER) AS cost_micros,
        DATE(segments_date) AS spend_date,
        DATETIME(last_extracted_at) AS extracted_at
    FROM bronze_costs
),

ranked AS (
    SELECT
        spend_date,
        account_id,
        campaign_id,
        campaign_name,
        extracted_at,
        cost_micros,
        ROW_NUMBER() OVER (
            PARTITION BY spend_date, account_id, campaign_id
            ORDER BY extracted_at DESC, cost_micros DESC, campaign_name ASC
        ) AS extraction_rank,
        COUNT(*) OVER (PARTITION BY spend_date, account_id, campaign_id) AS extraction_count
    FROM typed
)

SELECT
    spend_date,
    account_id,
    campaign_id,
    campaign_name,
    extracted_at,
    cost_micros,
    extraction_count
FROM ranked
WHERE extraction_rank = 1;
