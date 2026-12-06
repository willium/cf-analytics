# Native DuckDB for AI Agents on Cloudflare (`cf-analytics`)

This proposal outlines how to turn Basin into a complete analytical environment.

Cloudflare currently ingests events, manages Iceberg tables on R2, and runs distributed SQL over them. Four core pieces remain missing: a database that accepts persistent connections, isolated compute sized per user, managed ingestion for external data, and a direct query path from Workers.

```
Sources → Jobs and Pipelines → Tables on R2 (Iceberg, DuckLake) → Compute (interactive · batch · distributed) → Bindings, SQL endpoint, agents, dashboards

```

The short version of the argument, with a measured worked case, is in [The case for analytical compute on Cloudflare](docs/why-cloudflare.md).

This repository contains a strategy document, system requirements, a design specification, and a runnable local prototype. You can [explore the interactive walkthrough](https://willium.github.io/cf-analytics/) or [run the prototype](#run-the-prototype). All product facts come from vendor documentation read on 2026-12-05. Unverified items and documentation gaps appear in [What is and is not verified](#what-is-and-is-not-verified).

## Summary

| Question | Answer |
| --- | --- |
| What is the gap? | Basin stores and scans data. It does not write data, run transformations, schedule jobs, connect to external sources, or serve a Worker through a binding. |
| What should Cloudflare build? | Add four capabilities to Basin: a query binding, managed analytical databases on DuckDB, data jobs with maintained sources, and managed DuckLake tables. Add distributed execution in the same SQL dialect once DuckDB Scales ships. Support [forks](#forks-many-parallel-analyses) across all layers so agents can run parallel analyses on the same data. |
| Who is the initial audience? | Teams building on Workers that need customer-facing or internal analytics. The service must also support external applications hosted outside Cloudflare. |
| Why would it succeed? | Cloudflare is building the platform agents run on, and every agent there already gets a transactional database. Agents also need analytical compute. Cloudflare is built for many small, isolated units that cost nothing idle, which is the shape of agents' analytical work, and forks of shared tables are something no one offers. Running DuckDB alone is not a differentiator because MotherDuck and Amazon Athena already offer it. See [the case](docs/why-cloudflare.md). |
| What is the primary risk? | Cloudflare container instances are too small and start too slowly for interactive analytics. Maintaining data connectors also requires a dedicated operations team. |

The product names in this document (Basin Databases, Basin Jobs, Basin Sources) are placeholders. None of these products exist today.

## Run the prototype

The local prototype uses native DuckDB, a DuckLake catalog, and a loopback HTTP client that Workers call with `fetch`. Each example creates a temporary directory, prints and verifies its results, and deletes its data on exit.

Install Node.js 22.18 or later and pnpm 10, then run the setup and demos:

```sh
pnpm install --frozen-lockfile
pnpm run setup
pnpm demo

```

| Example | Expected behavior |
| --- | --- |
| [Customer dashboard](examples/customer-dashboard/src/worker.ts) | Two organizations share the same customer ID. Row policies on both sides of the join return 4,200 cents in revenue for Acme and 900 cents for Harbor. |
| [Parallel agent analyses](examples/agent-forks/src/analysis.ts) | Eight hypotheses pin the same snapshot and write to identical table names in isolated namespaces. A reviewer compares row counts and promotes the seven orders that meet the threshold. |
| [Billing sync](examples/billing-sync/src/job.ts) | A duplicate invoice fails a validation check. A corrected retry resumes from the same source cursor. Two daily backfills replace their date ranges and record entries in the run history. |

Run a single example with `pnpm --filter <example-name> demo`, using `agent-forks-example`, `customer-dashboard-example`, or `billing-sync-example`. Run `pnpm test` to verify snapshots, promotion, expiry, restarts, and scheduling. Run `pnpm typecheck` to check the client, engine, and example code.

To start a persistent local server, set `ANALYTICS_TOKEN` to a development secret and run `pnpm --filter cf-analytics serve`. The server listens on `http://127.0.0.1:8788`. Set `DATA_DIR` to an absolute path to control where the server stores files. The Worker client requires `ANALYTICS_URL` and `ANALYTICS_TOKEN`, which grant full engine access. The examples use trusted SQL and fixture data.

The walkthrough demonstrates the proposed managed service. The prototype simplifies several parts: it runs all queries in one process, stores files on local disk, measures budgets in elapsed statement seconds, and uses an in-memory billing fixture. Views and a SQL guard enforce row policies. Production tenant isolation, per-fork compute, R2 integration, managed scheduling, and a native Worker binding remain design work.

## Background

This proposal originated from a public discussion thread. Three observations from that thread define the scope:

1. **Workers Analytics Engine has narrow limits.** Calling `env.ANALYTICS.writeDataPoint()` replaces an ingestion pipeline with one non-blocking call. This works well for metrics, but it cannot support customer-facing analytics that join events with customer, plan, and invoice tables.
2. **Developers want a D1 equivalent for DuckDB.** Bundling DuckDB as WebAssembly inside a Worker is a workaround. Developers need a first-party analytical database with native execution, resource limits, persistence, and a Worker binding.
3. **A binding alone is insufficient.** A database is only useful when you can load data into it and keep that data current. Cloudflare needs to provide a complete analytical environment.

## Current Cloudflare capabilities

| Product | Capabilities | Limitations |
| --- | --- | --- |
| [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/) | Non-blocking writes from a Worker; SQL queries over HTTP or the [Analytics SQL binding](https://developers.cloudflare.com/analytics/sql-api/workers-binding/). | Limits each data point to 20 blobs, 20 doubles, and 1 index, with 250 points per invocation. Retains sampled data for 3 months. Queries one table at a time without `JOIN` or `UNION`. |
| [Basin Pipelines](https://developers.cloudflare.com/basin-pipelines/) | Ingests events over HTTP, Worker bindings, or Logpush; transforms rows with SQL; writes Iceberg, Parquet, or JSON to R2. | Accepts push sources only. No connectors pull from databases or SaaS APIs. |
| [Basin Catalog](https://developers.cloudflare.com/basin-catalog/) | Provides an Iceberg REST catalog inside an R2 bucket with compaction and snapshot expiration. | Compaction only performs bin-packing. Customers must host their own query engines (DuckDB, Spark, Trino, Snowflake, StarRocks, Polars, PyIceberg). |
| [Basin SQL](https://developers.cloudflare.com/basin-sql/) | Runs distributed, serverless SQL over Basin Catalog tables at $2.50 per TB scanned. | Read-only. Accessible through Wrangler or REST with an API token, with no Worker binding. Heavy joins can time out, and scan budgets block some aggregates and all window functions. Latency and concurrency numbers are undocumented. |
| [D1](https://developers.cloudflare.com/d1/), [Durable Objects](https://developers.cloudflare.com/durable-objects/) | Provides transactional SQLite with Worker bindings. | Limited to 10 GB per database or object. Single-threaded row store. |
| [Containers](https://developers.cloudflare.com/containers/), [Sandbox](https://developers.cloudflare.com/sandbox/) | Starts Linux instances on demand from a Worker. | Defaults to 4 vCPU, 12 GiB memory, and 20 GB ephemeral disk. Cold starts take 1 to 3 seconds. |
| [Workflows](https://developers.cloudflare.com/workflows/), [Cron Triggers](https://developers.cloudflare.com/workers/configuration/cron-triggers/), [K2](https://developers.cloudflare.com/k2/) | Provides durable multistep execution, schedules, and a durable log (public beta). | General-purpose tools. Scheduled and queue Workers have a 15-minute wall-time limit. No runtime exists for long Python batch jobs. |

Basin Pipelines, Basin Catalog, and Basin SQL are generally available. The storage and scan layers exist today.

### Five capability gaps

| Gap | Current workaround |
| --- | --- |
| **No Worker query binding for Basin.** | Store an API token as a secret and call the REST API with `fetch()`. |
| **No write-capable engine.** Basin SQL rejects `INSERT`, `CREATE`, `UPDATE`, and `DELETE`. | Run transformations on an external engine and write back through the Iceberg catalog. |
| **No external data ingestion.** | Buy a third-party ingestion tool, or build and operate custom sync scripts. |
| **No data job runtime.** | Run an external orchestrator, or assemble one from Containers, Workflows, and Cron Triggers. |
| **No per-tenant analytical compute.** | Stay within Analytics Engine limits, bundle DuckDB-Wasm, or buy an external analytics service. |

Every workaround pushes compute—and usually a duplicate copy of the data—off Cloudflare.

### Why WebAssembly in a Worker fails

A Worker isolate has 128 MB of memory and a 64 MiB uncompressed size limit. DuckDB relies on parallel execution, a buffer manager that spills to local disk, and a local cache for remote data. A Worker isolate provides none of these. WebAssembly works for small files, but it cannot deliver a persistent database with predictable billing and resource limits.

Running DuckDB inside Durable Objects alongside SQLite uses the right addressing model: one named, single-writer database per tenant. SQLite in Durable Objects is native code embedded in the runtime, not WebAssembly, so the 128 MB limit on the isolate's JavaScript memory need not bind a native DuckDB beside it. How the runtime accounts for SQLite's memory is not documented in the pages read. Native DuckDB could run in the runtime for an agent's small analyses, or in Containers for large scans split into buckets; see [why native](docs/why-cloudflare.md#why-native-not-webassembly).

## Market changes outside Cloudflare

Four 2026 releases turned DuckDB from an embedded library into a foundation for managed cloud services.

| Release | Description | Relevance |
| --- | --- | --- |
| [DuckLake 1.0](https://ducklake.select/) (April 2026; 1.1 in October) | MIT-licensed lakehouse format storing metadata in a SQL database and data in Parquet. Supports multi-table ACID transactions, snapshots, time travel, and small-write inlining. | Multiple processes can read and write one dataset. Inlining prevents small Worker writes from generating thousands of tiny files. |
| [Quack](https://duckdb.org/quack/) (announced May 2026) | HTTP client-server protocol for DuckDB with multiple concurrent writers. Supported by DuckDB-Wasm. | Turns DuckDB into a connectable server. Lacks default TLS and warns against internet exposure, which Cloudflare's edge handles well. |
| [DuckDB Scales](https://ducklabs.com/news/2026/12/01/duckdb-scales/) (December 1, 2026) | DuckDB extension that distributes queries across workers. A coordinator splits plans into stages, and workers exchange intermediate files through object storage without direct communication. | Provides one SQL dialect from a single node to hundreds. See [Distributed execution in one dialect](#5-distributed-execution-in-one-dialect) for current limitations. |
| [Amazon Athena powered by DuckDB](https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/) (preview, December 1, 2026) | Uses DuckDB and Scales as Athena's engine in five regions. AWS claims queries run up to 2x faster at up to 50% lower cost than Athena v3. | AWS now sells managed DuckDB over S3, directly competing with Basin SQL. |

[MotherDuck](https://motherduck.com/) sets the baseline for managed DuckDB:

| Capability | MotherDuck implementation |
| --- | --- |
| Isolated compute | Dedicated DuckDB instance per user, customer, or agent in five sizes ($0.60 to $24 per compute-unit hour). The three smallest sizes start in ~100 ms and scale to zero. |
| Read scaling | Up to 16 eventually consistent read replicas per database. |
| Lakehouse | Managed DuckLake (public preview) supporting customer buckets on S3, R2, GCS, and Azure. |
| Data jobs | [Flights](https://motherduck.com/product/flights) (public preview): scheduled Python jobs with database access, 0.5 to 4 vCPU, up to 8 hours, billed per second. |
| Agents | MCP server for queries, schemas, and Flights, using isolated read-only compute by default. |

Because MotherDuck already ships isolated compute, managed DuckLake, and data jobs, Cloudflare cannot position those features as unique. R2's zero egress fees are also not exclusive, because MotherDuck already reads and writes R2 buckets.

## Strategy

### Core thesis

Every Durable Object has SQLite; every agent should have DuckDB. Cloudflare is building the platform agents run on, and it already gives each agent a transactional database. Agents also compute over data: files they are handed, API exports, logs, Parquet in R2. Most of that data fits on one machine, so an agent needs an analytical engine of its own, native, next to R2, and forkable, not a seat in a warehouse. [The case for analytical compute on Cloudflare](docs/why-cloudflare.md) makes the argument and works through a 10 TB cleaning job with measured numbers.

Customer-facing analytics and data jobs are later uses of the same engine. The original framing still describes them: combine application events, production databases, and billing data, keep them current, and query them from code, notebooks, agents, or dashboards, without assembling an ingestion vendor, an orchestrator, a warehouse, a credentials system, and a dashboard host.

### Cloudflare's advantages

| Advantage | Basis |
| --- | --- |
| **First-party data origin.** | Requests, logs, Analytics Engine points, D1 rows, and queue messages originate on Cloudflare. They can land in tables without crossing a vendor boundary. |
| **Unified access control.** | The Worker serving a page already authenticates the user. A tenant-scoped binding removes token exchanges and duplicate permission systems. |
| **Built-in orchestration.** | MotherDuck notes that Flights is not a worker pool with a queue or distributed state, pointing users to Airflow or Prefect for complex workflows. Cloudflare already has Workflows, Queues, and Cron Triggers in the same account. |
| **Distribution.** | Every Workers account can add a database with one configuration block. Platforms hosting thousands of customer apps can provision databases the same way they provision Workers. |
| **Compute cost.** | At Cloudflare's list rates, raw container compute costs roughly half as much as an equivalent managed job runtime elsewhere. See [Pricing](#pricing). |

### Claims to avoid

| Claim | Reason to avoid |
| --- | --- |
| "An edge warehouse" | Analytical performance depends on compute proximity to storage, not proximity to the user. The edge handles authentication, connection termination, and result caching. |
| "Exclusive R2 access" | External engines, including MotherDuck, already use R2. Cloudflare must compete on integration and total cost. |
| "Free egress, so compute on Cloudflare" | R2 egress is free wherever the compute runs. It is a reason to store data on R2. The reasons to compute on Cloudflare are throughput next to the bucket, fan-out without managing machines, and forks. |
| "Agents eliminate connector maintenance" | Agents make initial connectors cheaper to write, but schema changes, broken pagination, expired credentials, and flaky APIs still require dedicated owners. |
| "A Workers add-on" | Restricting access to Workers limits the product to a developer feature rather than a standalone data business. |

### Non-goals

* **Replacing Analytics Engine.** Keep it for high-volume, sampled metrics.
* **Replacing Basin SQL.** Keep it for pay-per-scan queries over large tables until a distributed engine shares the database dialect.
* **Building a BI tool.** Dashboards are web applications, which Cloudflare already hosts.
* **Building a transactional database.** D1 and Durable Objects handle transactional workloads.

## Target users

| User | Goal | Missing capabilities |
| --- | --- | --- |
| Product engineering teams | Embed customer-facing usage, revenue, or activity analytics in an app. | Joins, per-tenant isolation, page-load latency, and a Worker binding. |
| Small engineering teams | Answer business questions across app events, production databases, and billing. | Maintained data sources, scheduled transformations, and notebook access. |
| AI agents | Investigate datasets in parallel, test transformations, and repair pipelines. | Per-analysis [forks](#forks-many-parallel-analyses) with isolated compute and spend caps, promotion workflows, and job management tools. |
| Multi-tenant platforms | Provide analytics to thousands of hosted customer apps without managing individual warehouses. | API-driven database provisioning at Workers for Platforms scale, with near-zero idle cost. |
| External applications | Use Cloudflare as an analytical backend from another cloud. | Standard endpoints, credentials, and zero dependency on Workers. |

These users present two distinct scaling problems:

* **Many small independent workloads:** Fifty agents or five thousand tenants need high concurrency, strict isolation, and shared access to underlying storage.
* **One large workload:** A single massive join requires distributed execution.

Distributed execution solves the second problem, but most of the addressable market sits in the first.

## Product specification

### 1. A query binding for Basin SQL

Start by letting Workers query Basin SQL through a binding, matching the Analytics Engine pattern:

```ts
const { rows } = await env.LAKE.query(
  "SELECT plan, count(*) AS accounts FROM app.accounts GROUP BY plan",
);

```

Ship three supporting items in the same phase:

* Deliver Analytics Engine datasets to Basin tables on demand, unsampled and retained past 3 months.
* Export D1 and Durable Object SQLite tables to Basin on a schedule. (Change data capture for D1 is a larger, separate effort noted in the [Subscriptions proposal](https://github.com/willium/cf-subscriptions).)
* Publish latency and concurrency benchmarks for Basin SQL so teams can evaluate it for user-facing pages.

This phase requires no new engine. It closes the most visible gap and measures demand for querying analytical data from application code.

### 2. Basin Databases: managed analytical compute

A Basin Database is a named resource with a Worker binding, similar to D1. It runs a native DuckDB process inside an isolated instance attached to R2 tables.

```jsonc
// wrangler.jsonc (proposed)
{
  "basin_databases": [{ "binding": "ANALYTICS_DB", "database": "acme" }]
}

```

```ts
// Customer-facing dashboard: the Worker has already authenticated the request.
const db = env.ANALYTICS_DB.scope({ tenant: session.orgId, access: "read" });

const { rows } = await db.query(
  `SELECT date_trunc('day', o.created_at) AS day, count(*) AS orders, sum(o.total) AS revenue
     FROM orders o JOIN customers c USING (customer_id)
    WHERE o.created_at > now() - INTERVAL 30 DAY
    GROUP BY 1 ORDER BY 1`,
);

```

| Requirement | Specification |
| --- | --- |
| Full SQL with writes | Support `CREATE TABLE AS`, `INSERT`, `UPDATE`, `DELETE`, views, and the DuckDB function library so transformations run on Cloudflare. |
| Scoped isolation | Assign each scope (tenant, user, or agent) its own instance so workloads cannot interfere with or read each other. |
| Row and table policies | Enforce policies inside the engine rather than relying on string concatenation in application code. |
| Fast scale-to-zero | Charge nothing for idle scopes. Start small instances in roughly 100 ms (matching MotherDuck) rather than the 1 to 3 seconds of a standard container cold start. |
| Workload classes | Run interactive queries, batch jobs, and backfills on separate instances so backfills do not degrade dashboards. |
| Predictable limits | Enforce per-scope memory, time, and spend caps to stop runaway queries. |
| Universal access | Provide a Worker binding, an HTTPS SQL API, and a Quack endpoint so any DuckDB client can `ATTACH` the database. Keep Iceberg REST catalog access for external engines. |
| MCP server | Expose query, schema inspection, and job management tools with read-only access by default. |

Because DuckDB already works with Basin Catalog, this phase can run on Iceberg tables without waiting for DuckLake. Write compatibility from DuckDB to Basin Catalog has not yet been tested.

### 3. Basin Jobs and Basin Sources: keeping data current

Running a script is compute; keeping a dataset current is a product. Ingestion determines whether customers load useful data into the warehouse.

**Basin Sources** are Cloudflare-maintained connectors for common data sources:

| Source | Mechanism |
| --- | --- |
| D1, Durable Object SQLite | Scheduled exports first; change data capture later. |
| PostgreSQL and MySQL | Snapshots and incremental syncs through [Hyperdrive](https://developers.cloudflare.com/hyperdrive/), followed by logical replication. |
| Analytics Engine, Workers logs, Logpush | Direct delivery to tables. |
| Billing and SaaS APIs (Stripe first) | Maintained connectors with automated schema management. |
| External object storage | Scheduled or event-driven copies into R2 tables. |

```sh
# Proposed CLI syntax
wrangler basin sources create postgres --hyperdrive prod-db --tables orders,customers --into acme.app

```

**Basin Jobs** provide a managed runtime for custom Python and SQL workloads:

```jsonc
// wrangler.jsonc (proposed)
{
  "basin_jobs": [{
    "name": "invoice-enrichment",
    "entry": "jobs/enrich.py",
    "schedule": "*/15 * * * *",
    "size": "standard",
    "secrets": ["CRM_API_KEY"],
    "database": "acme",
    "publishes": ["billing.invoices_enriched"]
  }]
}

```

| Requirement | Specification |
| --- | --- |
| Python packages | Support `requirements.txt`, including [dlt](https://dlthub.com/) for unmaintained sources. |
| Triggers | Support cron schedules, API calls, R2 or queue events, and upstream job completion. |
| Incremental state | Provide a platform-managed cursor store so jobs resume cleanly and retries do not duplicate rows. |
| Backfills | Run historical date ranges on separate compute without interrupting scheduled runs. |
| Atomic publishing | Commit a run's output atomically so partial results are never visible. |
| Run history | Record logs, row counts, duration, cost, and the resulting table snapshot for every run. |
| Freshness alerts | Define an expected update interval per published table and alert when a table falls behind. |
| Versioning | Tag each deploy as a version, link runs to versions, and support single-command rollbacks. |
| Agent operations | Allow agents to write jobs, deploy them, read failure logs, and propose fixes while the platform manages scheduling, retries, and alerts. |

MotherDuck's Flights documentation covers scheduling, logs, and versioning, but relies on dlt for incremental state and templates for alerting, without documenting a backfill mechanism. Building state, backfills, and freshness alerting directly on Cloudflare Workflows creates a more complete runtime.

### 4. Managed DuckLake tables

Keep Iceberg because external engines rely on it and Basin Catalog is generally available. Evaluate DuckLake as a second managed format for three technical advantages:

| Property | Benefit on Cloudflare |
| --- | --- |
| Small-write inlining | Workers write a few rows at a time. Iceberg creates new files and metadata on every commit, requiring background compaction. DuckLake inlines small batches in the catalog and flushes to Parquet later. |
| Multi-table transactions | Jobs that update multiple tables publish all changes atomically or none at all. |
| Concurrent readers and writers | Per-scope instances share tables without holding private copies. |

Customers should interact with tables, permissions, and snapshots rather than Parquet files and catalog servers.

DuckLake delegates access control to its catalog database and lacks constraints, keys, and indexes. Cloudflare would need to provide the permission layer. Because DuckLake writes Iceberg-compatible Parquet files and can export to Iceberg, supporting both formats avoids data lock-in.

### 5. Distributed execution in one dialect

Basin SQL uses its own read-only dialect and limits. A developer who outgrows a single Basin Database instance currently has to rewrite queries for a different engine.

DuckDB Scales solves this by running the same dialect across distributed workers. Its coordinator also executes queries on a single node and returns whichever finishes first. Because workers are stateless, tasks are idempotent, and intermediate data moves through object storage, the design fits R2's zero-transfer-fee model.

However, Cloudflare cannot depend on Scales yet:

| Constraint | Impact |
| --- | --- |
| Available only in Amazon Athena preview | External teams cannot run or test it today. |
| Open-source release planned for H1 2027; license unstated | Both the timeline and licensing terms are unconfirmed. |
| Benchmarked on 256 workers (32 vCPU, 256 GiB) with S3 Express One Zone | Exceeds Cloudflare's default 4 vCPU / 12 GiB container limits; R2 exchange speed is unmeasured. |
| Fixed overhead of a few hundred milliseconds per query | Unsuitable for small interactive queries. |

**Recommendation:** Ship phases 1 through 4 using single-node compute and Basin SQL. Evaluate Scales on Cloudflare infrastructure after its public release.

## Forks: many parallel analyses

An agent investigating a problem runs multiple analyses in parallel and keeps only the best result. Sub-agents follow the same pattern. Each analysis needs a **fork**: a private, writable view of the data pinned to a specific snapshot that is cheap to create and easy to discard.

Cloudflare already forks code and agent state, but not analytical data:

| Resource | Current Cloudflare support |
| --- | --- |
| Code | [Artifacts](https://developers.cloudflare.com/artifacts/) provides `repo.fork()` for parallel exploration from a shared baseline. |
| Agent state | [Sub-agents](https://developers.cloudflare.com/agents/agent-class/sub-agents/) run as child Durable Objects with isolated storage via `Promise.all`. |
| Analytical data | None. Basin Catalog lacks branches and tags. D1 Time Travel cannot clone or fork databases. |

### Prior art

| System | Branch scope | Merge behavior | Conflict unit | Expiration |
| --- | --- | --- | --- | --- |
| [Iceberg branches](https://iceberg.apache.org/docs/latest/branching/) | Single table | Fast-forward | None (single table) | Per-reference retention |
| [Project Nessie](https://projectnessie.org/) | Whole catalog | Replays source changes onto target | Configured per table | Garbage collection cutoff |
| [Bauplan](https://docs.bauplanlabs.com/concepts/catalog-and-branches) | Whole catalog | Atomic; rejects if a table changed on both sides | Whole tables | None (manual cleanup) |
| [lakeFS](https://docs.lakefs.io/) | Object-store repository | Three-way with pre-merge hooks | Whole files | Per-branch retention |
| [Neon](https://neon.com/docs/introduction/branching) | Postgres database (copy-on-write) | None (reset or restore only) | Not applicable | TTL up to 30 days |
| MotherDuck | Database (zero-copy clone) | None | Not applicable | None |
| DuckLake | None (top priority on 2.0 roadmap; no release date) | — | — | — |

Three design constraints emerge from these systems:

* **No system merges rows.** All merges operate on whole tables or files.
* **Table-level branches are insufficient.** Analyses read multiple tables that must be pinned to the same point in time. Iceberg branches also share a single schema across branches, preventing safe schema experiments.
* **Existing branch models target humans.** They assume a few long-lived branches managed manually. Neon supports expiration, but it cannot merge changes back.

Bauplan comes closest to agent requirements by providing catalog-level branches and running every write job in a transactional branch. Its gaps are missing automatic expiration and relying on convention rather than permissions to protect the main branch.

### Human branches vs. agent forks

| Property | Human branches | Agent forks |
| --- | --- | --- |
| Volume | A handful | Hundreds per task, nested under sub-agents |
| Lifetime | Days | Minutes |
| Outcome | Usually merged | Usually discarded |
| Naming | Chosen manually | Derived from task ID so retries reuse the fork |
| Cleanup | Manual | Automatic |
| Cost control | Trust | Hard ceiling per fork, carved from parent budget |
| Review | Human reads a diff | Parent agent or human reads a compact summary |

### Proposed fork design

| Rule | Behavior |
| --- | --- |
| **Forks are the default.** | Agent connections automatically open a fork. Agents never hold a write handle to shared tables. |
| **Unified scope.** | A fork pins all tables to one catalog snapshot, runs on its own compute instance, and can share an ID with an Artifacts fork and a sub-agent. |
| **Zero-copy creation.** | Creating a fork writes a single pointer. Multiple forks share base files and regional caches. |
| **Automatic expiration.** | Every fork has a TTL. Expiration deletes any files written exclusively by that fork. |
| **Hierarchical budgets.** | Each fork enforces spend, memory, and time caps deducted from its parent's budget. |
| **Promote instead of merge.** | Promotion publishes selected tables to the parent in one commit. It fails if any target table changed on the parent since the fork began. |
| **Re-run stale forks.** | If input tables changed, re-run the fork's recorded SQL statements on a fresh snapshot instead of reconciling conflicts. |
| **Gated promotion.** | Validation checks can block promotion. Promotion requires a separate permission from forking so a parent agent or human must approve. |
| **Durable state lives in tables.** | Temporary compute state dies with the instance. Durable outputs live in the catalog. |
| **Full lineage.** | Each fork logs its base snapshot, executed statements, input tables, and cost so results are reproducible. |

```ts
// Proposed: an orchestrating agent tests eight hypotheses against one snapshot.
const base = env.ANALYTICS_DB.scope({ agent: run.id });

const forks = await Promise.all(
  hypotheses.map((h) => base.fork({ name: h.id, ttl: "2 hours", budget: { usd: 2 } })),
);
await Promise.all(forks.map((fork, i) => fork.query(hypotheses[i].sql)));

const diff = await forks[3].diff();
// { added: ["retention_by_cohort"], changed: [], rows: { retention_by_cohort: 1840 }, cost: { usd: 0.31 } }

await forks[3].promote({ tables: ["retention_by_cohort"], checks: ["keys_not_null"] });
// The remaining seven forks expire automatically.

```

Expose these operations as MCP tools (`fork`, `query`, `diff`, `request_promote`, `discard`). Make forks addressable via connection strings and Iceberg REST paths (like Nessie) so notebooks and external engines can inspect them without custom clients.

The `diff` operation returns a compact summary: added, changed, or dropped tables; schema changes; row counts; and optional sample rows. This keeps comparisons within an agent's context window.

### Two-stage rollout

| Stage | Capabilities | Dependencies |
| --- | --- | --- |
| **Stage 1: Overlay forks** | Read all tables at a pinned snapshot. Write new tables to a private namespace. Promote by registering those tables in the parent. | Snapshot pinning and private namespaces. Basin Catalog documents both, though this workflow is untested. |
| **Stage 2: Catalog branches** | Modify existing tables and schemas inside a fork. Promote multiple tables atomically with per-table conflict detection. | Catalog-wide commits and named references in Basin Catalog, or DuckLake 2.0 branching. |

Most analytical tasks derive new tables, so Stage 1 covers the majority of use cases without waiting on catalog changes. Stage 2 supports agents that repair existing pipelines. Define the fork interface at the product layer so Stage 1 ships on Iceberg and Stage 2 adopts whichever catalog adds branching first.

### Engineering challenges

| Challenge | Details |
| --- | --- |
| **Storage isolation** | Basin Catalog vends R2 credentials scoped to the entire bucket. Untrusted agent forks must run on managed compute that never exposes raw storage credentials. |
| **Orphaned file cleanup** | Basin Catalog maintenance does not delete files unreferenced by any snapshot. Fork expiration needs its own garbage collection. |
| **Snapshot retention** | Parent compaction and expiration must not delete files pinned by active forks. Short default TTLs bound storage retention. |
| **Stale inputs** | Detecting changed output tables is straightforward. Handling changed input tables requires a configurable policy (warn, reject, or re-run), enabled by logging read lineage. |
| **Mid-analysis forking** | Container snapshots (in beta) capture filesystems, not memory or running processes. Forking mid-analysis starts a new instance and re-reads tables, which requires fast instance startup. |
| **Instance density** | Running hundreds of concurrent forks multiplies the fast-start requirement from [Basin Databases](#2-basin-databases-managed-analytical-compute). |

## System design

### Architecture

| Layer | Foundation | Responsibility |
| --- | --- | --- |
| Storage | R2 | Stores Parquet files with zero transfer fees to compute or external engines. |
| Catalog | Basin Catalog (Iceberg); proposed managed DuckLake catalog | Manages tables, snapshots, permissions, and maintenance. |
| Interactive compute | Native DuckDB in isolated instances, addressed like Durable Objects | Runs one instance per scope with local hot-data caching and scale-to-zero. |
| Batch compute | Isolated instances in a separate pool | Runs jobs, backfills, and exploratory queries. |
| Distributed compute | Basin SQL now; same-dialect engine later | Handles scans and joins that exceed single-instance memory. |
| Control plane | Workflows, Cron Triggers, Queues, Secrets | Manages schedules, retries, job state, and credentials. |
| Access layer | Worker binding, HTTPS, Quack, Iceberg REST, MCP | Handles authentication, policies, connection termination, and result caching. |

### Key design decisions

| Decision | Choice | Rationale |
| --- | --- | --- |
| Query engine | Native DuckDB | Cloudflare's internal analytics use ClickHouse, which fits shared clusters with fixed schemas. Customer workloads need many small, isolated databases with full SQL over open formats and zero idle cost. DuckDB fits this shape and has active ecosystem momentum. |
| Compute placement | Same region as the R2 bucket | Storage-to-compute throughput dictates query latency. Requests still enter at the nearest edge location for authentication and cached responses. |
| Addressing model | Name and scope, matching Durable Objects | Containers already route through Durable Objects. Mapping a scope to one instance provides single-writer semantics and a persistent warm cache. |
| Startup latency | Warm pools and snapshot restore | A 1 to 3 second cold start works for batch jobs but fails for dashboards. Achieving sub-second starts requires new infrastructure. |
| Multi-tenant sharing | Share R2 tables via the catalog, never processes or memory | Strict compute isolation is the core guarantee. Snapshots make storage-level sharing safe. |
| Agent safety | Default to forks with spend caps and TTLs | Prevents fifty concurrent agents from corrupting shared tables or running up bills without relying on prompt compliance. |
| SQL dialects | DuckDB SQL for databases and jobs; explicit endpoint for Basin SQL | Silently routing queries between different SQL dialects causes size-dependent errors. Keep them separate until a distributed engine shares DuckDB's dialect. |
| Edge responsibilities | Connection termination and result caching | Repeating a dashboard query for 1,000 viewers should execute once and serve from Cloudflare's cache. |

### Open problem: hosting the DuckLake catalog

DuckLake requires an ACID SQL database (PostgreSQL, MySQL, SQLite, or DuckDB) for metadata. Neither D1 nor Durable Object SQLite exposes a local file or standard wire protocol to a DuckDB process inside a container.

| Option | Pros | Cons |
| --- | --- | --- |
| DuckDB catalog server per lake over Quack | Stays within the DuckDB ecosystem; documented by DuckLake. | Requires durable disk for containers, which is not available by default. |
| Adapter storing catalog tables in a Durable Object | Durable, single-writer, and already replicated. | Adds custom code to every query's critical path; 10 GB limit per object. |
| Customer's PostgreSQL via Hyperdrive | Requires no new storage infrastructure. | Unmanaged; forces the customer to operate the catalog. |

The first option is the strongest candidate if Cloudflare adds durable storage to container instances. Prototype this before committing DuckLake to the roadmap.

### Required Cloudflare infrastructure

| Requirement | Current state | Gap |
| --- | --- | --- |
| High-memory instances | 12 GiB default max ("can be increased") | Offer 32 GiB+ analytical instances as standard shapes. |
| Persistent local disk | Ephemeral disk; beta snapshots capped at 20 GB | Add cache volumes so restarted instances avoid re-reading R2. |
| Sub-second startup | 1 to 3 second cold starts | Build warm pools or snapshot restore for small instances. |
| Engine policy enforcement | None | Bind row and table policies directly to compute scopes. |
| Unified job control plane | Separate Workflows, Cron Triggers, and Secrets | Combine state, backfills, publishing, freshness, and run history into one resource. |
| Connector operations | None | Staff a team to maintain connectors when upstream APIs change. |

## Pricing

Align three billing meters with how customers consume resources:

| Workload | Meter | Comparable |
| --- | --- | --- |
| Interactive and batch compute | Instance size × seconds (zero when idle) | MotherDuck instances (billed per second) |
| Distributed scans | Bytes scanned | Basin SQL ($2.50 per TB) |
| Managed sources | Rows or bytes delivered | Basin Pipelines sinks ($0.03 to $0.06 per GB) |

Storage bills at standard R2 rates, and catalog operations bill at Basin Catalog rates.

Comparing Cloudflare's published container rates ($0.000020 per vCPU-second, $0.0000025 per GiB-second) against MotherDuck Flights (the only MotherDuck product with published instance shapes):

| Shape | Raw Cloudflare Containers compute | MotherDuck Flights (US) |
| --- | --- | --- |
| 2 vCPU, 16 GB | $0.29 / hour | $0.60 / hour |
| 4 vCPU, 32 GB | $0.58 / hour | $1.20 / hour |

These Cloudflare figures apply published unit rates to shapes Containers does not yet offer, excluding disk and free-tier usage. Pricing a managed Cloudflare service at or below MotherDuck's rate leaves roughly 50% gross margin to cover the control plane. MotherDuck does not publish vCPU or memory specs for its interactive instances, so that lane cannot be compared directly.

Note that Analytics Engine's pricing page currently states usage is unbilled. Moving customers from an unbilled product to a paid database will create pricing friction.

## Delivery phases

| Phase | Deliverables | Dependencies | Validation goal |
| --- | --- | --- | --- |
| **1. Measure and bind** | Basin SQL Worker binding; the native-versus-WebAssembly gap measured on the [worked case](docs/why-cloudflare.md#a-worked-case-cleaning-10-tb-of-card-transactions); how the runtime accounts for SQLite memory in Durable Objects. | None | Confirm demand for querying from Workers, and size the case for native DuckDB. |
| **2. DuckDB for every agent** | Native DuckDB beside SQLite in Durable Objects, or in a sidecar; overlay forks of shared tables through the Agents SDK and MCP. | Runtime memory budget; fast start | Agents use forks by default, and analyses run without managing machines. |
| **3. Fan-out over R2** | Containers running DuckDB on one bucket each, writing into a fork. | Larger instance shapes, fast start at a fan-out of 1,000, measured R2 throughput | The 10 TB cleaning case finishes in minutes at close to the extrapolated cost. |
| **4. Applications and jobs** | Tenant scopes for customer-facing analytics; Basin Jobs and managed sources for D1, PostgreSQL, MySQL, and Stripe. | Phase 2 engine; connector operations team | Customers trust Cloudflare to keep datasets current. |
| **5. Catalog branches and scale-out** | Managed DuckLake with branches that change existing tables; same-dialect distributed execution. | Catalog host; catalog-wide commits; DuckDB Scales release and licence | One dialect handles an agent's small query and a 100 TB join. |

Phases 2 and 3 can run in parallel once phase 1 has measured the native gap. Phase 4 reuses the phase 2 engine and does not wait for phase 5.

### Success metrics

These proposed targets require validation during rollout:

| Metric | Target |
| --- | --- |
| Time from deployed Worker to first multi-source join | Under 10 minutes using only Cloudflare services. |
| Warm interactive query on a small scope | Fast enough to load a page without a loading spinner. |
| Idle tenant database cost | Storage fees only. |
| Maintained source freshness | Meet stated update intervals with automated breach alerts. |
| Adoption within Workers | Share of new Workers projects that provision a database. |
| External adoption | Share of database traffic originating outside Workers. |

## Risks and open questions

| Risk | Impact | Mitigation |
| --- | --- | --- |
| **Instance limits and cold starts** | A 12 GiB instance with multi-second cold starts cannot compete with 100 ms startups elsewhere. | Gate Phase 2 on infrastructure benchmarks before announcing. |
| **Connector maintenance burden** | Broken connectors erode trust faster than missing ones. | Maintain a short, well-staffed list of core sources; use Basin Jobs and dlt for the long tail. |
| **Upstream concentration** | DuckDB, DuckLake, and Quack come from one small organization that also partners with AWS and MotherDuck. | Rely on MIT-licensed core projects and open table formats. Avoid depending on Scales until its license is public. |
| **Two overlapping engines** | Customers may struggle to choose between Basin SQL and Basin Databases. | State the boundary clearly: use Basin SQL for pay-per-scan over massive tables, and Basin Databases for interactive queries and writes. |
| **Partner friction** | MotherDuck runs on R2 and drives storage revenue. | Keep R2 and Basin Catalog completely open to external engines. Compete on integration, not lock-in. |
| **Catalog hosting** | Managed DuckLake lacks an obvious metadata store on Cloudflare. | Build a prototype before committing to the roadmap. |
| **Fork leaks and isolation** | Discarded forks leave orphaned files, and bucket-level R2 tokens break tenant isolation. | Build dedicated fork garbage collection and run untrusted agent forks exclusively on managed compute. |
| **Market ceiling** | Limiting usage to Workers caps the total addressable market. | Ship external HTTPS and Quack endpoints in Phase 2. |

### Customer discovery questions

1. Do teams building customer-facing analytics on Workers prefer per-tenant compute isolation or a shared database with row policies?
2. After production databases and billing, which three data sources do small teams need most?
3. Do multi-tenant platforms prefer paying per database, per query, or via a bundled platform fee?
4. How much do teams outside Cloudflare value zero egress fees compared to keeping compute in their primary cloud?
5. When an agent's fork has stale inputs at promotion time, do teams prefer a warning, a rejection, or an automatic re-run?

## What is and is not verified

Nothing in this proposal has been built or benchmarked in production.

**Verified by the local prototype** (DuckDB 2.0.1 and DuckLake, in one Node process; `pnpm test` and `pnpm demo`):

* Sibling forks pinned to one catalog snapshot keep reading it after the parent changes, and write same-named tables without colliding.
* Promotion is rejected when a table the fork read has changed. `onStale: "rerun"` re-executes the fork's recorded statements on the new base. Promotion is rejected as a conflict when the promoted table changed on the parent.
* Fork state and pinned data survive an engine restart. Expiry closes a fork and its children.
* Row policies applied on both sides of a join give two tenants different results from the same SQL.
* A promotion publishes several tables in one catalog snapshot. Expiry deletes the files only the fork wrote and leaves shared tables readable.
* A job whose check fails publishes nothing and keeps its cursor. The corrected retry resumes from that cursor. Two scheduler deliveries for one slot start one run.

**Not verified by the prototype:** the Worker example runs under Node and has not run in Workers; nothing runs in a Container or reads R2; all forks share one process, so there is no per-fork compute; budgets count elapsed statement seconds; tenant isolation relies on views and a SQL guard, not engine-level security.

**Verified from vendor documentation on 2026-12-05:**

* Cloudflare limits, availability, and pricing for Analytics Engine, Basin Pipelines, Basin Catalog, Basin SQL, D1, Durable Objects, Containers, Workers, and K2.
* MotherDuck instance sizes, pricing, read scaling, managed DuckLake, Flights, and MCP server.
* Announcements for DuckLake 1.0/1.1, Quack, DuckDB Scales, and Amazon Athena powered by DuckDB.
* Branching documentation for Iceberg, Project Nessie, lakeFS, Bauplan, Neon, MotherDuck, and DuckLake; forking documentation for Cloudflare Artifacts, D1, Durable Objects, Containers, and the Agents SDK.

**Documentation gaps and conflicts:**

| Item | Status |
| --- | --- |
| Basin Catalog support for Iceberg branches or multi-table commits | Undocumented and untested. Stage 1 overlay forks assume snapshot pinning and private namespaces work, which is also untested. |
| Nessie merge conflict detection | SQL reference defines per-table merge behavior, but read pages do not detail the detection mechanism. |
| Nessie license and 2026 governance | Not stated on read pages. |
| Iceberg branching and Nessie SQL/REST pages | Read via summarizing fetches rather than verbatim. No syntax is quoted. |
| Artifacts merge support | Mentioned as a use case, but no merge API appeared in read documentation. |
| Basin SQL latency, concurrency, time limits, and result-size limits | Undocumented on read pages. |
| Analytics Engine billing | Pricing page (last updated April 2026) states usage is not yet billed; this may be outdated. |
| Cloudflare managed PostgreSQL | Checked only Hyperdrive, which connects to external databases. |
| Basin Catalog access control and D1 read replication | Documentation pages not read. |
| DuckDB Scales license, cost, and non-AWS behavior | Unstated by authors. |
| Quack production release and license | Planned for DuckDB 2.0; neither release status nor license was confirmed. |
| Non-DuckDB DuckLake engines | Project blog lists Apache DataFusion only; read/write coverage unstated. |
| MotherDuck Flights plan availability | Product page and docs conflict on whether all plans include Flights. |
| MotherDuck Flights launch date, retry policy, and secrets handling | Not on read pages. |

**Unverified vendor claims:** Athena's "2x faster" and "50% less" figures, DuckDB Scales TPC-H benchmarks, and MotherDuck's startup times.

**Unmeasured assumptions:**

* DuckDB on Cloudflare instances reading R2 meets interactive latency targets.
* DuckDB's write coverage to Basin Catalog Iceberg tables supports production transformations.
* Small Cloudflare instances can achieve ~100 ms startup times.
* DuckLake inlining improves small-write workloads enough to justify a second table format.
* The estimated compute margin in [Pricing](#pricing) holds under real utilization.
* Default forks produce better or cheaper agent analyses than shared read-only connections.

## Sources

| Topic | Links |
| --- | --- |
| Basin | [Overview](https://developers.cloudflare.com/basin/), [Pipelines](https://developers.cloudflare.com/basin-pipelines/), [Catalog](https://developers.cloudflare.com/basin-catalog/), [SQL limitations](https://developers.cloudflare.com/basin-sql/reference/limitations-best-practices/) |
| Analytics Engine | [Limits](https://developers.cloudflare.com/analytics/analytics-engine/limits/), [SQL statements](https://developers.cloudflare.com/analytics/analytics-engine/sql-reference/statements/), [Pricing](https://developers.cloudflare.com/analytics/analytics-engine/pricing/) |
| Containers | [Limits](https://developers.cloudflare.com/containers/platform/limits/), [Pricing](https://developers.cloudflare.com/containers/platform/pricing/) |
| DuckDB | [Scales announcement](https://duckdb.org/2026/12/01/duckdb-scales.html), [Scales architecture](https://ducklabs.com/news/2026/12/01/duckdb-scales/), [Quack](https://duckdb.org/quack/), [Quack protocol post](https://duckdb.org/2026/05/12/quack-remote-protocol.html) |
| DuckLake | [Overview](https://ducklake.select/), [FAQ](https://ducklake.select/faq.html), [1.1 release](https://ducklake.select/2026/10/21/ducklake-11/) |
| MotherDuck | [Flights](https://motherduck.com/product/flights), [Flights concepts](https://motherduck.com/docs/concepts/flights/), [Pricing](https://motherduck.com/product/pricing/), [Instance sizes](https://motherduck.com/docs/about-motherduck/billing/duckling-sizes/), [DuckLake](https://motherduck.com/docs/integrations/file-formats/ducklake/) |
| Amazon Athena | [Announcement](https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/) |
| Branching prior art | [Nessie](https://projectnessie.org/guides/about/), [Iceberg branching](https://iceberg.apache.org/docs/latest/branching/), [lakeFS internals](https://docs.lakefs.io/concepts/internals/), [Bauplan branches](https://docs.bauplanlabs.com/concepts/catalog-and-branches), [Neon branch expiration](https://neon.com/docs/guides/branch-expiration), [MotherDuck `CREATE DATABASE](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/create-database)`, [DuckLake roadmap](https://ducklake.select/roadmap.html) |
| Cloudflare forking | [Artifacts](https://developers.cloudflare.com/artifacts/), [Sub-agents](https://developers.cloudflare.com/agents/agent-class/sub-agents/), [D1 Time Travel](https://developers.cloudflare.com/d1/reference/time-travel/), [Container snapshots](https://developers.cloudflare.com/containers/guides/snapshots/), [Basin Catalog access control](https://developers.cloudflare.com/basin-catalog/platform/role-based-access-control/) |
| Related proposal | [Cloudflare Subscriptions](https://github.com/willium/cf-subscriptions) |
