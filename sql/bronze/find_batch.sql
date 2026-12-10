SELECT batch_seq
FROM bronze_load_batches
WHERE source = :source AND file_sha256 = :file_sha256;
