# Data Work on Cloudflare (`cf-analytics`)

[Read the full proposal at willium.github.io/cf-analytics](https://willium.github.io/cf-analytics/).

This repository contains a proposal and local prototype for running native DuckDB on Cloudflare. It uses disposable, zero-copy forks over R2 storage.

* Cloudflare lacks analytical compute over Parquet and Iceberg tables in R2. D1 and Durable Objects handle transactions, and Analytics Engine handles telemetry.
* Each agent gets its own DuckDB instance and a private, expiring fork of one R2 snapshot.
* Agents can run hundreds of parallel analyses without writing to shared tables.

For more details, read [the case for Cloudflare](docs/why-cloudflare.md) and the [10 TB card-cleaning benchmark](bench/card-cleaning/README.md).

*Note: Basin Databases, Basin Jobs, and Basin Sources are placeholder names. These products do not exist.*

## Run the prototype

The prototype uses native DuckDB, a DuckLake catalog, and a loopback HTTP client that Workers call with `fetch`. Each demo runs in a temporary directory and verifies its own output. It deletes the temporary files when finished.

**Prerequisites:** Node.js 22.18 or later, and pnpm 10.

```sh
pnpm install --frozen-lockfile
pnpm run setup
pnpm demo

```

### Examples

* **[Agent forks](examples/agent-forks/src/analysis.ts):** Runs 8 hypotheses against one snapshot using identical table names in isolated namespaces. A reviewer then promotes the 7 orders that exceed the threshold.
* **[Customer dashboard](examples/customer-dashboard/src/worker.ts):** Demonstrates two organizations that share a customer ID. Row policies on both sides of the join isolate the results (Acme sees 4,200 cents; Harbor sees 900 cents).
* **[Billing sync](examples/billing-sync/src/job.ts):** Shows a duplicate invoice failing a validation check. A corrected retry resumes from the same cursor, and daily backfills replace their assigned date ranges.

To run a single example, use `pnpm --filter <name> demo`. Replace `<name>` with `agent-forks-example`, `customer-dashboard-example`, or `billing-sync-example`.

Run the test suite and type checker:

```sh
pnpm test       # Tests snapshots, promotion, expiry, restarts, and scheduling
pnpm typecheck

```

### Persistent server

Start a persistent server at `[http://127.0.0.1:8788](http://127.0.0.1:8788)`:

```sh
ANALYTICS_TOKEN=dev-secret pnpm --filter cf-analytics serve

```

* Set `DATA_DIR` to an absolute path to specify the storage location.
* Pass `ANALYTICS_URL` and `ANALYTICS_TOKEN` to the Worker client.
* The token grants full access to the engine. These examples assume trusted SQL.

### Benchmark

The benchmark generates 51 million synthetic rows (1.09 GB). It requires only the `duckdb` CLI:

```sh
cd bench/card-cleaning
duckdb < generate.sql
duckdb < clean.sql

```

## What the prototype verifies

Running `pnpm test` and `pnpm demo` verifies the following behaviors on DuckDB 2.0.1 and DuckLake:

* Sibling forks stay pinned to their original snapshot after the parent changes. Writes to tables with the same name do not collide.
* Promotion happens in one atomic commit. It fails if the target table changed on the parent. Setting `onStale: "rerun"` replays the statements on the new base.
* Forks survive server restarts. When a fork expires, the system closes the fork and its children. It deletes fork-only files and keeps shared tables.
* Row policies on both sides of a join isolate tenant data.
* Failed job checks publish no data and keep the source cursor unchanged.

### Limitations

This prototype runs as a single Node.js process on local disk. It does not include the following features:

* Cloudflare Workers, Containers, or R2 integration.
* Engine-level isolation. Row policies currently use views and a SQL guard.
* Per-fork compute, fast Container startup, or Worker bindings.
* Resource-based budgets. Current budgets count only statement seconds.

## Design

* **Engine:** Native DuckDB runs beside SQLite in Durable Objects for small queries, and in Containers near R2 for large scans. DuckDB-Wasm hits the 128 MB isolate limit and cannot spill to disk.
* **Access and scale-out:** Clients connect over an HTTP protocol similar to [Quack](https://duckdb.org/quack/). Large queries fan out across stateless Containers through R2, similar to [Scales](https://ducklabs.com/news/2026/12/01/duckdb-scales/).
* **Tables:** The design targets Iceberg first through [Basin Catalog](https://developers.cloudflare.com/basin-catalog/). It targets [DuckLake](https://ducklake.select/) as the long-term format for SQL metadata, multi-table ACID transactions, and small-write inlining.
* **Gaps:** Containers default to 12 GiB of memory and 1 to 3 second cold starts. Interactive workloads require more memory and faster startup. Managed DuckLake also requires a durable catalog host.

## Related

* [Cloudflare Subscriptions](https://github.com/willium/cf-subscriptions): Programmable web event subscriptions.
