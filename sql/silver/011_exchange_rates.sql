-- Grain: currency x valid_from_utc. Latest loaded file only.
-- RATE = units of CURRENCY per 1 EUR (BASE), so amount_eur = amount_local / rate (D-003).
-- Offsets like "+0100" are rewritten to "+01:00" so SQLite converts the bounds to UTC.

DROP VIEW IF EXISTS silver_exchange_rates;

CREATE VIEW silver_exchange_rates AS
SELECT
    landed.currency,
    landed.base AS base_currency,
    CAST(rate AS REAL) AS rate,
    DATETIME(
        SUBSTR(landed.valid_from, 1, 23) || SUBSTR(landed.valid_from, 25, 3) || ':' || SUBSTR(landed.valid_from, 28, 2)
    ) AS valid_from_utc,
    DATETIME(
        SUBSTR(landed.valid_to, 1, 23) || SUBSTR(landed.valid_to, 25, 3) || ':' || SUBSTR(landed.valid_to, 28, 2)
    ) AS valid_to_utc
FROM bronze_exchange_rates AS landed
WHERE landed.batch_seq = (
    SELECT MAX(batches.batch_seq) AS latest_batch_seq
    FROM bronze_load_batches AS batches
    WHERE batches.source = 'exchange_rates'
);
