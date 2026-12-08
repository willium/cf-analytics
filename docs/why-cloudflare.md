# The case for analytical compute on Cloudflare

**Claim:** Cloudflare wants to be where agents run. Every agent on Cloudflare already gets its own transactional database. It should also get its own analytical engine: native DuckDB next to R2, with data it can fork.

The [README](../README.md) outlines the proposal. This document explains why it fits Cloudflare, which arguments don't hold up, and what a measured benchmark can tell us about one real workload.

## The argument

1. **Cloudflare is building the platform agents run on.** It already gives an agent a runtime (Workers), state ([Durable Objects](https://developers.cloudflare.com/durable-objects/) and [sub-agents](https://developers.cloudflare.com/agents/agent-class/sub-agents/)), a computer ([Sandbox](https://developers.cloudflare.com/sandbox/)), a browser (Browser Run), code that can be forked ([Artifacts](https://developers.cloudflare.com/artifacts/)), and models (Workers AI).
2. **Cloudflare already decided that every agent gets a database.** Every Durable Object has SQLite, and the Agents SDK exposes it as [`this.sql`](https://developers.cloudflare.com/agents/api-reference/store-and-sync-state/). It's built for transactional work like looking up and updating individual rows.
3. **Agents also need to compute over data.** Much of that work is aggregation, whether the data comes from a CSV, an API export, logs, or Parquet files in R2. A model can't read a hundred thousand rows on its own. It has to write a query and read the answer. SQLite is row-oriented and slow at scans and aggregates. That's where a columnar engine fits.
4. **Most of that data is small.** MotherDuck was founded on the observation that most analytical workloads fit on one machine ([Big Data is Dead](https://motherduck.com/blog/big-data-is-dead/)). An agent's working set is usually smaller still. An agent needs an engine of its own, not a seat in a warehouse.
5. **So the missing primitive is analytical compute for each agent.** DuckDB next to SQLite, one per agent or tenant, reading R2, with forks so that many analyses can run against the same data at once.

In one line: every Durable Object has SQLite; every agent should have DuckDB.

## Why it fits Cloudflare: granularity, not geography

Being closer to the user doesn't make a join faster. The fit is granularity.

Warehouses are built around a few large clusters that stay up. Cloudflare is built for millions of small, isolated units that cost nothing while idle: Workers, Durable Objects, and sub-agents. That suits agents running many short analyses and throwing most of them away. Even a large job can run this way if the data can be split, as the [worked case](#a-worked-case-cleaning-10-tb-of-card-transactions) shows.

## Why native, not WebAssembly

DuckDB already runs in a Worker as WebAssembly. Per node, native execution is better on every axis that matters for analytics:

| | DuckDB-Wasm in a Worker | Native DuckDB |
|---|---|---|
| Cores | One thread per isolate | Every core, through parallel execution |
| Memory | [128 MB per isolate](https://developers.cloudflare.com/workers/platform/limits/), shared with the engine itself | Gigabytes |
| Disk | None, so a large join, sort, or window must fit in memory | Spills to local disk |
| Reading R2 | Through `fetch`, with six simultaneous connections per request | DuckDB's own parallel range reads |
| Vector instructions | WebAssembly's 128-bit SIMD | Whatever the CPU provides |
| Extensions | Only those built for WebAssembly | DuckLake, Iceberg, and the object-storage reader as native binaries |

Those limits compound on a real scan. We haven't measured how large the gap is, and that's the number we need to know whether native execution is worth the engineering.

**The precedent exists.** SQLite in Durable Objects is not WebAssembly. Cloudflare describes it as a database that ["executes as a local library embedded inside your application"](https://blog.cloudflare.com/sqlite-in-durable-objects/), in the same thread. A native DuckDB beside it is the same decision made for the other half of data work.

**The isolate's memory limit.** The 128 MB limit mentioned in the README applies to the isolate's JavaScript memory. A native engine compiled into the runtime would get whatever memory budget Cloudflare gives it. In particular, the docs don't explain how the runtime accounts for SQLite's memory today. That's worth clarifying before ruling the design in or out.

There are two places native DuckDB could run, and they suit different work:

| | In the runtime, beside SQLite | In a Container |
|---|---|---|
| Start | With the Durable Object | 1 to 3 seconds |
| Size | Bounded by what the runtime allows | Up to 4 vCPU and 12 GiB by default |
| Suits | An agent's own small analyses | Large scans split into many buckets |

## Forks are the new part

MotherDuck already gives each user or agent an isolated engine. The new part is a fork of shared tables for each agent, pinned to one catalog snapshot, with private writes, automatic expiry, a spending limit, and a way to promote the result worth keeping. MotherDuck clones databases but has no branches to merge back. Bauplan branches the whole catalog, but someone has to clean up the branches. The [proposal](https://willium.github.io/cf-analytics/#agent-workflow) shows the workflow, and the [prototype](../README.md#what-the-prototype-verifies) implements overlay forks on DuckLake.

## A worked case: cleaning 10 TB of card transactions

Consider a data scientist who wants an agent to try different cleaning strategies on about 1 TB of card transactions. Today they run DuckDB over Parquet in a Modal sandbox. They want to see what the table looks like after each rule, but every attempt makes a full pass over the data.

For the demonstration, scale that to 10 TB. That's too large for a laptop but nowhere near warehouse scale. The data scientist already uses DuckDB over Parquet, and doesn't need a warehouse to try ten throwaway rewrites of a table.

### What one container-sized engine does

[`bench/card-cleaning`](../bench/card-cleaning/README.md) generates 51 million synthetic transactions (1.09 GB of Parquet) and runs two strategies with DuckDB limited to 4 threads and 12 GB, the shape of the largest default Container:

| Strategy | Time (three runs) | Seconds per GB |
|---|---|---|
| A: drop pending, normalize merchant names, remove exact duplicates | 3.8 to 3.9 s | about 3.5 |
| B: A, plus duplicates within two minutes on the same card | 5.3 to 5.5 s | about 5.0 |

These runs used an Apple M5 laptop and a file on local disk, so the timings are optimistic for one cloud container reading from R2.

### One box is too slow; many small boxes are not

Both strategies compare rows only within the same card. Partition the Parquet files in R2 by a hash of the card ID, and each bucket can be cleaned independently.

| 10 TB, one strategy | Wall time | Container time | Compute cost at list price |
|---|---|---|---|
| One 4 vCPU container | 10 to 14 hours | 10 to 14 hours | about $4 to $5.50 |
| 1,024 buckets of about 10 GB, one container each | about 35 to 50 seconds, plus start-up | the same 10 to 14 hours | the same $4 to $5.50 |

At the listed Containers rates, 4 vCPU and 12 GiB cost $0.00011 per second, or about $0.40 per hour, before accounting for disk, R2 operations, or included usage. That fan-out uses 4,096 vCPU. At the default account limit of 15,000 concurrent vCPU, about three strategies can run at once.

The case does not need a warehouse or a distributed query engine. It needs many small native DuckDB instances, started quickly, each reading its own bucket from R2 and writing into its strategy's fork. That is the granularity argument with numbers attached.

Steps that cross cards, such as building one merchant dictionary for the whole dataset, need a second stage. That is where a single large native node, or eventually distributed execution, earns its place.

### Where free egress fits

R2 doesn't charge for egress, wherever the compute runs. The data scientist could store the dataset on R2 and keep using Modal. The case for running the work on Cloudflare is throughput from compute near the bucket, the ability to start a thousand engines without managing machines, and forks that keep ten strategies' outputs separate until one is promoted.

## Arguments to drop

| Argument | Why it does not hold |
|---|---|
| Edge analytics | Analytical speed depends on distance to the data, not to the user. |
| Free egress as the reason to compute on Cloudflare | It benefits any compute that reads R2, including competitors'. |
| A bundle of ingestion, orchestration, warehouse, and dashboards | Cloudflare wins with primitives that change a workload's economics, not by assembling mature SaaS categories. Jobs and dashboards are later uses of the engine, not the reason for it. |
| "We also run DuckDB" | MotherDuck and Amazon Athena already do. |

## What to measure next

1. **The native-versus-WebAssembly gap per node**: the same strategies in DuckDB-Wasm inside a Worker and in native DuckDB in a Container, on the same bucket.
2. **R2 throughput into one container**, to see whether a bucket can still finish in 35 to 50 seconds when it reads from object storage.
3. **Start-up and scheduling at a fan-out of 1,024**, and the cost of R2 operations at that fan-out.
4. **How the runtime accounts for SQLite memory in Durable Objects**, which decides whether DuckDB can run beside it.

## The demonstration

1. **Data.** Synthetic card transactions on R2 with known, injected problems: retried charges, merchant-name variants, pending and posted pairs, refunds, mixed currencies. Known problems give each strategy a score, not just a row count, and avoid handling real card data.
2. **Layout.** Parquet partitioned by card bucket, registered as one table.
3. **Agent loop.** An orchestrating agent proposes strategies as SQL and gives each one a fork. It scores them on a few buckets in seconds, then runs the best few across every bucket. Each container writes into its strategy's fork. The agent compares the summaries and promotes the winner in one commit.
4. **Baselines.** Run the same strategies on Modal against the same bucket, on one large machine, and in DuckDB-Wasm in Workers. Record wall time and cost for each.

Steps 1 to 3 can run locally on the [prototype](../README.md#run-the-prototype) at 10 to 100 GB. Running at 1 to 10 TB needs a Cloudflare account with Containers and an R2 bucket.
