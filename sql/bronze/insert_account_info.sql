INSERT INTO
    bronze_account_info (
        batch_seq,
        source_row,
        account_id,
        currency,
        channel_type,
        ad_platform,
        brand,
        campaign_objective,
        domain,
        language
    )
VALUES (
    :batch_seq,
    :source_row,
    :account_id,
    :currency,
    :channel_type,
    :ad_platform,
    :brand,
    :campaign_objective,
    :domain,
    :language
);
