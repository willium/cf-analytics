# Data Work on Cloudflare (`cf-analytics`)

[Read the full proposal at willium.github.io/cf-analytics](https://willium.github.io/cf-analytics/).

This repository proposes running native DuckDB on Cloudflare with disposable, zero-copy forks over R2. It also includes a local prototype of the fork workflow.

* Cloudflare lacks analytical compute over Parquet and Iceberg tables in R2. D1 and Durable Objects handle transactions, and Analytics Engine handles telemetry.
* In the proposal, each agent gets its own DuckDB instance and a private, expiring fork of a shared R2 snapshot.
* Agents can run hundreds of analyses in parallel without writing to shared tables.

For more details, read [the case for Cloudflare](docs/why-cloudflare.md) and the [10 TB card-cleaning benchmark](bench/card-cleaning/README.md).

*Note: Basin Databases, Basin Jobs, and Basin Sources are placeholder names. These products do not exist.*

## Run the prototype

The prototype uses native DuckDB and a DuckLake catalog. Workers reach it over loopback HTTP using `fetch`. Each demo runs in a temporary directory, checks its results, and cleans up when it finishes.

**Prerequisites:** Node.js 22.18 or later, and pnpm 10.

```sh
pnpm install --frozen-lockfile
pnpm run setup
pnpm demo

```

### Examples

* **[Agent forks](examples/agent-forks/src/analysis.ts):** Tests 8 hypotheses against one snapshot. The forks use the same table names in separate namespaces. A reviewer then promotes the 7 orders that exceed the threshold.
* **[Customer dashboard](examples/customer-dashboard/src/worker.ts):** Two organizations share a customer ID. Row policies on both sides of the join keep their results separate. Acme sees 4,200 cents, and Harbor sees 900 cents.
* **[Billing sync](examples/billing-sync/src/job.ts):** A duplicate invoice fails validation. After the invoice is corrected, the retry picks up at the same cursor. Daily backfills replace only their assigned date ranges.

To run just one example, use `pnpm --filter <name> demo`. The available names are `agent-forks-example`, `customer-dashboard-example`, and `billing-sync-example`.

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

* Set `DATA_DIR` to the absolute path where the engine should store its data.
* Pass `ANALYTICS_URL` and `ANALYTICS_TOKEN` to the Worker client.
* The token grants full access to the engine. These examples assume trusted SQL.

### Benchmark

You only need the `duckdb` CLI to run the benchmark. It generates 51 million synthetic rows (1.09 GB):

```sh
cd bench/card-cleaning
duckdb < generate.sql
duckdb < clean.sql

```

## What the prototype verifies

With DuckDB 2.0.1 and DuckLake, `pnpm test` and `pnpm demo` check that:

* Sibling forks stay pinned to their original snapshot after the parent changes. Writes to tables with the same name do not collide.
* Promotion takes one atomic commit. If the target table changed on the parent, promotion fails. Setting `onStale: "rerun"` replays the statements on the new base.
* Forks survive server restarts. Expiry closes a fork and its children and deletes their private files. Shared tables stay in place.
* Row policies on both sides of a join isolate tenant data.
* Failed job checks publish no data and keep the source cursor unchanged.

### Limitations

The prototype runs in one Node.js process and stores data on local disk. It does not yet have:

* Cloudflare Workers, Containers, or R2 integration.
* Engine-level isolation. Row policies currently use views and a SQL guard.
* Per-fork compute, fast Container startup, or Worker bindings.
* Resource-based budgets. Current budgets count only statement seconds.

## Design

* **Engine:** The proposal puts native DuckDB beside SQLite in Durable Objects for small queries and in Containers near R2 for large scans. DuckDB-Wasm is subject to the 128 MB isolate limit and cannot spill to disk.
* **Access and scale-out:** Clients connect over an HTTP protocol similar to [Quack](https://duckdb.org/quack/). Large queries fan out across stateless Containers through R2, similar to [Scales](https://ducklabs.com/news/2026/12/01/duckdb-scales/).
* **Tables:** The design starts with Iceberg through [Basin Catalog](https://developers.cloudflare.com/basin-catalog/). The long-term target is [DuckLake](https://ducklake.select/) for SQL metadata, multi-table ACID transactions, and small-write inlining.
* **Gaps:** Containers default to 12 GiB of memory and 1 to 3 second cold starts. Interactive workloads require more memory and faster startup. Managed DuckLake also requires a durable catalog host.

## Related

* [Cloudflare Subscriptions](https://github.com/willium/cf-subscriptions): Programmable web event subscriptions.
