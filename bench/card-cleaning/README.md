# Card-transaction cleaning benchmark

How long does a cleaning strategy take with DuckDB running within one container's limits? This benchmark measures it for the worked case in [The case for analytical compute on Cloudflare](../../docs/why-cloudflare.md#a-worked-case-cleaning-10-tb-of-card-transactions).

```sh
cd bench/card-cleaning
duckdb < generate.sql   # writes txns.parquet, about 1.1 GB, in about 15 s
duckdb < clean.sql      # runs two strategies with 4 threads and a 12 GB memory limit
```

## Data

`generate.sql` writes 51,250,000 rows: 50 million synthetic transactions and 1.25 million injected near-duplicates. Each row has a card, timestamp, amount (2% are refunds), raw merchant name with spelling variants, currency, and pending or posted status. The Parquet file is 1,086,703,170 bytes and uses million-row groups.

The injected problems are deliberately simple. The data is meant to time each strategy, not to score how well it cleans.

## Strategies

| Strategy | What it does |
|---|---|
| A | Drop pending rows, normalize merchant names with two regular expressions, remove exact duplicates on card, time, amount, and merchant |
| B | A, plus treat the same card, amount, and merchant within two minutes as a duplicate (a window over each card's transactions) |

Both strategies compare rows only within the same card, so each bucket of cards can be cleaned independently.

## Results

Three runs on 2026-12-05 used a 32 GB Apple M5 MacBook Pro, DuckDB 1.4.1, and a file on local disk, with `threads=4` and `memory_limit='12GB'`:

| Strategy | Run 1 | Run 2 | Run 3 | Seconds per GB of Parquet |
|---|---|---|---|---|
| A | 3.87 s | 3.84 s | 3.77 s | about 3.5 |
| B | 5.36 s | 5.30 s | 5.54 s | about 5.0 |

## What these numbers do not show

- **Reading from R2.** The file was on local NVMe. These runs don't measure how fast a container can read from R2.
- **Cloudflare hardware.** Four M5 performance cores are probably faster than four cloud vCPUs.
- **Scale.** Extrapolating to 1 TB or 10 TB assumes time grows linearly with data, which holds only while each bucket fits the container's memory and disk.
- **WebAssembly.** These runs don't cover the same queries in DuckDB-Wasm inside a Worker.
- **Cleaning quality.** The benchmark doesn't compare the results to a known correct answer.
