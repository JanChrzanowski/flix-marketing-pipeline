INSERT INTO
    bronze_costs (
        batch_seq,
        source_row,
        segments_date,
        customer_id,
        customer_descriptive_name,
        campaign_id,
        campaign_name,
        last_extracted_at,
        metrics_cost_micros
    )
VALUES (
    :batch_seq,
    :source_row,
    :segments_date,
    :customer_id,
    :customer_descriptive_name,
    :campaign_id,
    :campaign_name,
    :last_extracted_at,
    :metrics_cost_micros
);
