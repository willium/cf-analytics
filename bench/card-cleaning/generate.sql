-- Writes txns.parquet: 50 million synthetic card transactions plus 1.25 million injected near-duplicates (about 1.1 GB).
-- For timing only. The injected problems are crude and are not scored.
SET threads=8;
COPY (
  SELECT
    i AS txn_id,
    (hash(i) % 2000000)::BIGINT AS card_id,
    TIMESTAMP '2025-01-01' + to_seconds((hash(i*7) % 31536000)::BIGINT) AS ts,
    round(((hash(i*13) % 20000) / 100.0) * CASE WHEN hash(i*17) % 50 = 0 THEN -1 ELSE 1 END, 2) AS amount,
    ['STARBUCKS #'||(hash(i*3)%900), 'Starbucks Coffee', 'SQ *BLUE BOTTLE', 'AMZN Mktp US*'||(hash(i*5)%99999), 'Amazon.com', 'UBER *TRIP', 'Uber Technologies', 'SHELL OIL '||(hash(i*11)%5000)][1 + (hash(i*19) % 8)::INT] AS merchant_raw,
    ['USD','USD','USD','EUR','GBP'][1 + (hash(i*23) % 5)::INT] AS currency,
    CASE WHEN hash(i*29) % 10 = 0 THEN 'pending' ELSE 'posted' END AS status
  FROM range(50000000) t(i)
  UNION ALL
  SELECT i, (hash(i) % 2000000)::BIGINT, TIMESTAMP '2025-01-01' + to_seconds((hash(i*7) % 31536000 + 30)::BIGINT),
    round((hash(i*13) % 20000) / 100.0, 2), 'Starbucks Coffee', 'USD', 'posted'
  FROM range(0, 50000000, 40) t(i)
) TO 'txns.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000);
