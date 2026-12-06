# Card-transaction cleaning benchmark

How long does one cleaning strategy take on one container-sized DuckDB? This benchmark answers that for the worked case in [The case for analytical compute on Cloudflare](../../docs/why-cloudflare.md#a-worked-case-cleaning-10-tb-of-card-transactions).

```sh
cd bench/card-cleaning
duckdb < generate.sql   # writes txns.parquet, about 1.1 GB, in about 15 s
duckdb < clean.sql      # runs two strategies with 4 threads and a 12 GB memory limit
```

## Data

`generate.sql` writes 51,250,000 rows: 50 million synthetic transactions plus 1.25 million injected near-duplicates. Columns are card, timestamp, amount (2% are refunds), raw merchant name in several spellings, currency, and pending or posted status. The file is 1,086,703,170 bytes of Parquet in row groups of one million rows.

The injected problems are crude. The data is for timing, not for scoring how well a strategy cleans.

## Strategies

| Strategy | What it does |
|---|---|
| A | Drop pending rows, normalize merchant names with two regular expressions, remove exact duplicates on card, time, amount, and merchant |
| B | A, plus treat the same card, amount, and merchant within two minutes as a duplicate (a window over each card's transactions) |

Both strategies only compare rows from the same card, so a bucket of cards can be cleaned on its own.

## Results

Apple M5 MacBook Pro, 32 GB, DuckDB 1.4.1, file on local disk, `threads=4`, `memory_limit='12GB'`. Three runs on 2026-12-05:

| Strategy | Run 1 | Run 2 | Run 3 | Seconds per GB of Parquet |
|---|---|---|---|---|
| A | 3.87 s | 3.84 s | 3.77 s | about 3.5 |
| B | 5.36 s | 5.30 s | 5.54 s | about 5.0 |

## What these numbers do not show

- **Reading from R2.** The file was on local NVMe. Throughput from R2 into one container is not measured.
- **Cloudflare hardware.** Four M5 performance cores are probably faster than four cloud vCPUs.
- **Scale.** Extrapolating to 1 TB or 10 TB assumes time grows linearly with data, which holds only while each bucket fits the container's memory and disk.
- **WebAssembly.** The same queries in DuckDB-Wasm inside a Worker have not been run.
- **Cleaning quality.** Nothing is scored against a ground truth.
