# The case for analytical compute on Cloudflare

**Claim:** Cloudflare wants to be where agents run. Every agent on Cloudflare already gets its own transactional database. It should also get its own analytical engine: DuckDB, running natively, next to R2, and forkable.

This document argues for that claim, sets aside the weaker arguments for it, and works through one real workload with measured numbers. The [README](../README.md) has the full proposal; this is the reasoning that should come first.

## The argument

1. **Cloudflare is building the platform agents run on.** It already gives an agent a runtime (Workers), state ([Durable Objects](https://developers.cloudflare.com/durable-objects/) and [sub-agents](https://developers.cloudflare.com/agents/agent-class/sub-agents/)), a computer ([Sandbox](https://developers.cloudflare.com/sandbox/)), a browser (Browser Run), code that can be forked ([Artifacts](https://developers.cloudflare.com/artifacts/)), and models (Workers AI).
2. **Cloudflare already decided that every agent gets a database.** Every Durable Object has SQLite, and the Agents SDK exposes it as [`this.sql`](https://developers.cloudflare.com/agents/api-reference/store-and-sync-state/). That database is built for transactions: rows, lookups, updates.
3. **Agents also need to compute over data.** Much of the work an agent does with data is aggregation: a CSV it was handed, an API export, logs, Parquet files in R2. A model cannot read a hundred thousand rows; it has to write a query and read the answer. SQLite stores rows and is slow at scans and aggregates. A columnar engine is the other half.
4. **Most of that data is small.** MotherDuck was founded on the observation that most analytical workloads fit on one machine ([Big Data is Dead](https://motherduck.com/blog/big-data-is-dead/)). An agent's working set is usually smaller still. An agent needs an engine of its own, not a seat in a warehouse.
5. **So the missing primitive is analytical compute for each agent.** DuckDB next to SQLite, one per agent or tenant, reading R2, with forks so that many analyses can run against the same data at once.

In one line: every Durable Object has SQLite; every agent should have DuckDB.

## Why it fits Cloudflare: granularity, not geography

Proximity to the user does not make a join faster, so "edge analytics" is not the argument. The fit is granularity.

Warehouses are built for a few large clusters that stay up. Cloudflare is built for millions of small, isolated units that cost nothing while idle: Workers, Durable Objects, sub-agents. Agents produce analytical work in exactly that shape. They run many small analyses, each short-lived, and throw most of them away. Large jobs take the same shape when the data can be split, as the [worked case](#a-worked-case-cleaning-10-tb-of-card-transactions) shows.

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

The penalties multiply, so on a real scan the gap is large. The open question is how large, because that number is what justifies the engineering. It has not been measured here.

**The precedent exists.** SQLite in Durable Objects is not WebAssembly. Cloudflare describes it as a database that ["executes as a local library embedded inside your application"](https://blog.cloudflare.com/sqlite-in-durable-objects/), in the same thread. A native DuckDB beside it is the same decision made for the other half of data work.

**A correction to the README.** The README sets aside DuckDB inside Durable Objects because the isolate has 128 MB. That limit is for the isolate's JavaScript memory. A native engine compiled into the runtime would get whatever memory budget Cloudflare chooses to give it. How the runtime accounts for SQLite's memory today is not documented in the pages read, and that should be asked before ruling the design in or out.

There are two places native DuckDB could run, and they suit different work:

| | In the runtime, beside SQLite | In a Container |
|---|---|---|
| Start | With the Durable Object | 1 to 3 seconds |
| Size | Bounded by what the runtime allows | Up to 4 vCPU and 12 GiB by default |
| Suits | An agent's own small analyses | Large scans split into many buckets |

## Forks are the new part

Isolated engines alone are not new: MotherDuck already gives each user or agent its own instance. What nobody offers is a fork of shared tables for each agent: pinned to one catalog snapshot, private for writes, with an expiry and a spending limit, and a way to promote the one result worth keeping. MotherDuck clones databases but has no branches to merge back; Bauplan branches the whole catalog, but nothing removes its branches unless someone does. The [proposal](https://willium.github.io/cf-analytics/#agent-workflow) shows the fork workflow, and the [prototype](../README.md#what-the-prototype-verifies) implements overlay forks on DuckLake.

## A worked case: cleaning 10 TB of card transactions

A data scientist wants an agent to try different cleaning strategies on a dataset of card transactions, about 1 TB. Today they run DuckDB over Parquet in a Modal sandbox. The question for each strategy is simple: what does the table look like after this rule? But each try is a full pass over the data, so the feedback loop is slow.

For a demonstration, scale it to 10 TB: too large for a laptop, nowhere near warehouse scale. A warehouse is the wrong tool for trying ten throwaway rewrites of a table, and DuckDB over Parquet is the tool this person already chose.

### What one container-sized engine does

[`bench/card-cleaning`](../bench/card-cleaning/README.md) generates 51 million synthetic transactions (1.09 GB of Parquet) and runs two strategies with DuckDB limited to 4 threads and 12 GB, the shape of the largest default Container:

| Strategy | Time (three runs) | Seconds per GB |
|---|---|---|
| A: drop pending, normalize merchant names, remove exact duplicates | 3.8 to 3.9 s | about 3.5 |
| B: A, plus duplicates within two minutes on the same card | 5.3 to 5.5 s | about 5.0 |

Measured on an Apple M5 laptop with the file on local disk, so these are optimistic for one cloud container reading R2.

### One box is too slow; many small boxes are not

Both strategies only compare rows from the same card. Partition the Parquet on R2 by a hash of the card ID and each bucket can be cleaned on its own.

| 10 TB, one strategy | Wall time | Container time | Compute cost at list price |
|---|---|---|---|
| One 4 vCPU container | 10 to 14 hours | 10 to 14 hours | about $4 to $5.50 |
| 1,024 buckets of about 10 GB, one container each | about 35 to 50 seconds, plus start-up | the same 10 to 14 hours | the same $4 to $5.50 |

Cost uses the Containers rates in the README: 4 vCPU and 12 GiB cost $0.00011 per second, about $0.40 per hour, before disk, R2 operations, and included usage. A thousand containers use 4,096 vCPU, so the default account limit of 15,000 concurrent vCPU runs about three strategies at once.

The case does not need a warehouse or a distributed query engine. It needs many small native DuckDB instances, started quickly, each reading its own bucket from R2 and writing into its strategy's fork. That is the granularity argument with numbers attached.

Steps that cross cards, such as building one merchant dictionary for the whole dataset, need a second stage. That is where a single large native node, or eventually distributed execution, earns its place.

### Where free egress fits

R2 charges nothing for egress wherever the compute runs. That is a strong reason to keep this dataset on R2, and the data scientist could get that saving today while keeping Modal. It is not, by itself, a reason to run the compute on Cloudflare. The reasons to run it on Cloudflare are throughput from compute placed next to the bucket, fanning out a thousand engines without managing machines, and forks that keep ten strategies' outputs apart until one is promoted.

## Arguments to drop

| Argument | Why it does not hold |
|---|---|
| Edge analytics | Analytical speed depends on distance to the data, not to the user. |
| Free egress as the reason to compute on Cloudflare | It benefits any compute that reads R2, including competitors'. |
| A bundle of ingestion, orchestration, warehouse, and dashboards | Cloudflare wins with primitives that change a workload's economics, not by assembling mature SaaS categories. Jobs and dashboards are later uses of the engine, not the reason for it. |
| "We also run DuckDB" | MotherDuck and Amazon Athena already do. |

## What to measure next

1. **The native-versus-WebAssembly gap per node**: the same strategies in DuckDB-Wasm inside a Worker and in native DuckDB in a Container, on the same bucket.
2. **R2 throughput into one container**, which decides whether the 35-to-50-second bucket time survives contact with object storage.
3. **Start-up and scheduling at a fan-out of 1,024**, and the cost of R2 operations at that fan-out.
4. **How the runtime accounts for SQLite memory in Durable Objects**, which decides whether DuckDB can run beside it.

## The demonstration

1. **Data.** Synthetic card transactions on R2 with known, injected problems: retried charges, merchant-name variants, pending and posted pairs, refunds, mixed currencies. Known problems give each strategy a score, not just a row count, and avoid handling real card data.
2. **Layout.** Parquet partitioned by card bucket, registered as one table.
3. **Agent loop.** An orchestrating agent proposes strategies as SQL. Each strategy gets a fork. Strategies are scored on a few buckets in seconds; the best few run across every bucket, each container writing into its strategy's fork. The agent compares the forks' summaries, and the winner is promoted in one commit.
4. **Baselines.** The same strategies on Modal reading the same bucket, on one large machine, and in DuckDB-Wasm in Workers, each with wall time and cost.

Steps 1 to 3 can run locally on the [prototype](../README.md#run-the-prototype) at 10 to 100 GB. Running at 1 to 10 TB needs a Cloudflare account with Containers and an R2 bucket.
