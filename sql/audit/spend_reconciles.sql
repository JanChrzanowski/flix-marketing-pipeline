-- block: local spend must survive the silver joins unchanged, and EUR spend must survive the gold
-- aggregation unchanged. Returns 1 when either total differs.

WITH totals AS (
    SELECT
        (
            SELECT COALESCE(SUM(cost_micros), 0) FROM silver_costs
            WHERE spend_date BETWEEN :window_start AND :window_end
        ) AS deduped_local_micros,
        (
            SELECT COALESCE(SUM(cost_micros), 0) FROM silver_campaign_spend_eur
            WHERE spend_date BETWEEN :window_start AND :window_end
        ) AS enriched_local_micros,
        (
            SELECT COALESCE(SUM(cost_eur_micros), 0) FROM silver_campaign_spend_eur
            WHERE spend_date BETWEEN :window_start AND :window_end
        ) AS enriched_eur_micros,
        (
            SELECT COALESCE(SUM(spend_eur_micros), 0) FROM gold_daily_spend_staging
            WHERE run_id = :run_id
        ) AS gold_eur_micros
)

SELECT
    CASE
        WHEN deduped_local_micros = enriched_local_micros AND enriched_eur_micros = gold_eur_micros THEN 0
        ELSE 1
    END AS failing_rows
FROM totals;
