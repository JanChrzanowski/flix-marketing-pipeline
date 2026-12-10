-- warn: campaign-days whose latest extraction has several different costs at the same timestamp;
-- resolved by the tie-breaker in silver_costs (D-001).

WITH latest AS (
    SELECT
        customer_id,
        campaign_id,
        DATE(segments_date) AS spend_date,
        MAX(DATETIME(last_extracted_at)) AS extracted_at
    FROM bronze_costs
    WHERE DATE(segments_date) BETWEEN :window_start AND :window_end
    GROUP BY DATE(segments_date), customer_id, campaign_id
)

SELECT COUNT(*) AS failing_rows
FROM (
    SELECT latest.spend_date
    FROM latest
    INNER JOIN bronze_costs AS costs
        ON
            latest.customer_id = costs.customer_id
            AND latest.campaign_id = costs.campaign_id
            AND latest.spend_date = DATE(costs.segments_date)
            AND latest.extracted_at = DATETIME(costs.last_extracted_at)
    GROUP BY latest.spend_date, latest.customer_id, latest.campaign_id
    HAVING COUNT(DISTINCT costs.metrics_cost_micros) > 1
) AS tied;
