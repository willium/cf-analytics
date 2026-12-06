-- Two cleaning strategies over txns.parquet, limited to the shape of the largest default Cloudflare container (4 vCPU, 12 GiB).
SET threads=4; SET memory_limit='12GB'; SET temp_directory='spill';
.timer on
-- Strategy A: normalize merchants, drop pending, exact dedupe
COPY (
  SELECT DISTINCT ON (card_id, ts, amount, merchant)
    card_id, ts, amount, currency,
    regexp_replace(upper(regexp_replace(merchant_raw, '(\s*#\d+|\*.*|\s+\d+)$', '')), '\b(COFFEE|TECHNOLOGIES|\.COM|MKTP US|OIL)\b', '', 'g').trim() AS merchant
  FROM 'txns.parquet' WHERE status = 'posted'
) TO 'clean_a.parquet' (FORMAT parquet);
-- Strategy B: same, plus fuzzy dedupe within 2 minutes per card and amount
COPY (
  WITH n AS (
    SELECT card_id, ts, amount, currency,
      regexp_replace(upper(regexp_replace(merchant_raw, '(\s*#\d+|\*.*|\s+\d+)$', '')), '\b(COFFEE|TECHNOLOGIES|\.COM|MKTP US|OIL)\b', '', 'g').trim() AS merchant
    FROM 'txns.parquet' WHERE status = 'posted'
  )
  SELECT * FROM n
  QUALIFY coalesce(ts - lag(ts) OVER (PARTITION BY card_id, amount, merchant ORDER BY ts) > INTERVAL 2 MINUTE, true)
) TO 'clean_b.parquet' (FORMAT parquet);
SELECT (SELECT count(*) FROM 'clean_a.parquet') AS a_rows, (SELECT count(*) FROM 'clean_b.parquet') AS b_rows;
