-- Grain: account_id. Latest loaded file only.

DROP VIEW IF EXISTS silver_account_info;

CREATE VIEW silver_account_info AS
SELECT
    landed.account_id,
    landed.currency,
    landed.channel_type AS channel,
    landed.ad_platform,
    landed.brand,
    landed.domain,
    landed.language,
    NULLIF(campaign_objective, '') AS campaign_objective
FROM bronze_account_info AS landed
WHERE landed.batch_seq = (
    SELECT MAX(batches.batch_seq) AS latest_batch_seq
    FROM bronze_load_batches AS batches
    WHERE batches.source = 'account_info'
);
