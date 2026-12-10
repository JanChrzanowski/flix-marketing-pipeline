-- Partition overwrite: the whole window is replaced, so reruns and late data never duplicate spend.

DELETE FROM gold_daily_spend
WHERE spend_date BETWEEN :window_start AND :window_end;
