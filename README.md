# Cloudflare for data work (`cf-analytics`)

A product proposal: **make Basin a place where analytical work gets done, not a set of services to assemble.**

Cloudflare already ingests events, manages Iceberg tables on R2, and runs distributed SQL over them. What it does not have is the rest of an analytical environment: a database a program can hold a connection to, compute that is sized and isolated per user, a way to keep external data current, and a query path from a Worker.

```
Sources → Jobs and Pipelines → Tables on R2 (Iceberg, DuckLake) → Compute (interactive · batch · distributed) → Bindings, SQL endpoint, agents, dashboards
```

This repository pairs a strategy, requirements, and design document with a runnable local prototype. [Explore the interactive walkthrough](https://willium.github.io/cf-analytics/) or [run the examples](#run-the-prototype). Product facts come from vendor documentation read on 2026-12-05 and are listed with their gaps in [what is and is not verified](#what-is-and-is-not-verified).

## Summary

| Question | Answer |
|---|---|
| What is the gap? | Basin stores and scans data. It does not write, transform, schedule, connect to outside sources, or answer a Worker through a binding. |
| What should Cloudflare build? | Four additions to Basin: a query binding, managed analytical databases on DuckDB, data jobs with maintained sources, and managed DuckLake tables. A fifth, distributed execution in the same SQL dialect, waits on DuckDB Scales. Across all of them, [forks](#forks-many-parallel-analyses) let agents run many analyses in parallel on the same data. |
| Who is it for first? | Teams building on Workers who need customer-facing or internal analytics. That is the starting market, not the limit: the service must be fully usable from applications hosted elsewhere. |
| Why would it win? | Integration and distribution. The application, its analytical data, its data jobs, and its access controls live in one environment. "We also run DuckDB" is not a differentiator; MotherDuck and now Amazon Athena already do. |
| What is the biggest risk? | Cloudflare's container instances are small and slow to start for this workload, and the ingestion business is an operations commitment, not a feature. |

The working names below (Basin Databases, Basin Jobs, Basin Sources) are placeholders. None of them exist.

## Run the prototype

The examples use native DuckDB, a DuckLake catalog, and a loopback HTTP client that a Worker can call through `fetch`. Each demo seeds a temporary directory, prints its results, checks them, and removes its data when it finishes. Use Node.js 22.18 or later and pnpm 10.

```sh
pnpm install --frozen-lockfile
pnpm run setup
pnpm demo
```

| Example | What to look for |
|---|---|
| [Customer dashboard](examples/customer-dashboard/src/worker.ts) | Two organizations reuse the same customer ID. Row policies on both sides of the join give Acme 4,200 cents in revenue and Harbor 900. |
| [Parallel agent analyses](examples/agent-forks/src/analysis.ts) | Eight hypotheses pin the same snapshot. Each writes its own table under the same name. A reviewer compares row counts and promotes the seven orders meeting the chosen threshold. |
| [Billing sync](examples/billing-sync/src/job.ts) | A duplicate invoice fails a check. A corrected retry picks up the same source position. Two daily backfills replace their date ranges and appear in the run history. |

To run one demo, use `pnpm --filter agent-forks-example demo` (or `customer-dashboard-example` or `billing-sync-example`). Run `pnpm test` for snapshot, promotion, expiry, restart, and scheduler checks. Run `pnpm typecheck` to check the client, engine, and example sources.

For a persistent local database, set `ANALYTICS_TOKEN` to a development secret and run `pnpm --filter cf-analytics serve`. The server listens at `http://127.0.0.1:8788`. Set `DATA_DIR` to an absolute path to choose the storage directory. The Worker's server-side client takes `ANALYTICS_URL` and `ANALYTICS_TOKEN`. The credential grants full engine access. The examples use trusted application SQL and fixture data.

The walkthrough shows the proposed managed service. The prototype runs all queries in one process, keeps files on local disk, measures budget in elapsed statement seconds, and uses an in-memory billing fixture. Row policies are implemented with views and a SQL guard. Production tenant isolation, per-fork compute, R2 integration, managed scheduling and a native Worker binding remain design work.

## Where this started

The proposal grew out of a public thread and a follow-up discussion. Three claims from them shape the document:

1. **Workers Analytics Engine is a strong primitive, and it stops early.** `env.ANALYTICS.writeDataPoint()` replaces an ingestion pipeline with one non-blocking call. It suits metrics. It does not suit customer-facing analytics that join events to customers, plans, and invoices.
2. **"Do for DuckDB what D1 did for SQLite."** Developers can already bundle DuckDB as WebAssembly into a Worker. That is a workaround. The request is a first-party analytical database with native execution, resource limits, and persistence, reached through a binding.
3. **A binding is too small a goal.** Getting useful data into the database, and keeping it current, decides whether the database is ever used. The larger product is a complete environment for analytical work.

The first two claims describe a feature. The third describes a business, and it is the one this document argues for.

## What Cloudflare has today

| Product | What it does | Where it stops |
|---|---|---|
| [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/) | Non-blocking writes from a Worker; SQL over the result through an HTTP API or the [Analytics SQL binding](https://developers.cloudflare.com/analytics/sql-api/workers-binding/) | 20 blobs, 20 doubles, and 1 index per point; 250 points per invocation; three months of retention; sampled; one table per query, with no `JOIN` or `UNION` |
| [Basin Pipelines](https://developers.cloudflare.com/basin-pipelines/) | Ingests events over HTTP, Worker bindings, or Logpush; transforms rows with SQL; writes Iceberg, Parquet, or JSON to R2 | Sources are things that push to it. No connector reads a database or a SaaS API. |
| [Basin Catalog](https://developers.cloudflare.com/basin-catalog/) | Iceberg REST catalog inside an R2 bucket, with compaction and snapshot expiration | Compaction is bin-packing only. Documented engines (DuckDB, Spark, Trino, Snowflake, StarRocks, Polars, PyIceberg) are all ones the customer runs. |
| [Basin SQL](https://developers.cloudflare.com/basin-sql/) | Distributed, serverless SQL over Basin Catalog tables at $2.50 per TB scanned | Read-only: "a query engine, not a database." Reached through Wrangler or REST with an API token; no Worker binding. Heavy joins "may time out", and several aggregates and all window functions are rejected above a scan budget. No documented latency or concurrency figures. |
| [D1](https://developers.cloudflare.com/d1/), [Durable Objects](https://developers.cloudflare.com/durable-objects/) | Transactional SQLite with bindings | 10 GB per database or object; a row store, single-threaded per database |
| [Containers](https://developers.cloudflare.com/containers/), [Sandbox](https://developers.cloudflare.com/sandbox/) | Linux instances started on demand from a Worker | 4 vCPU, 12 GiB memory, and 20 GB disk per instance by default; disk is ephemeral; cold starts "often in the 1-3 second range" |
| [Workflows](https://developers.cloudflare.com/workflows/), [Cron Triggers](https://developers.cloudflare.com/workers/configuration/cron-triggers/), [K2](https://developers.cloudflare.com/k2/) | Durable multistep execution, schedules, and a durable log (public beta) | General-purpose. Scheduled and queue Workers have a 15-minute wall-time limit, and no documented runtime exists for long Python batch jobs. |

Basin and its three products are generally available. The storage and scan layers are in place.

### The five gaps

| Gap | What a customer does about it today |
|---|---|
| **No query path from a Worker to Basin.** | Stores an API token as a secret and calls the REST endpoint with `fetch()`. |
| **No engine that writes.** Basin SQL rejects `INSERT`, `CREATE`, `UPDATE`, and `DELETE`. | Runs transformations in an engine hosted elsewhere and writes back through the Iceberg catalog. |
| **No way to bring outside data in.** | Buys an ingestion vendor, or writes and operates sync scripts. |
| **No runtime for data jobs.** | Runs an orchestrator elsewhere, or builds one from Containers, Workflows, and Cron Triggers. |
| **No per-tenant analytical compute.** | Uses Analytics Engine within its limits, bundles DuckDB as WebAssembly, or buys a customer-facing analytics service. |

Each workaround moves the workload, and usually the data's second copy, off Cloudflare.

### Why WebAssembly in a Worker is not the answer

A Worker isolate has 128 MB of memory and a 64 MiB uncompressed size limit. DuckDB's strengths are parallel execution, a buffer manager that spills to local disk, and a cache of remote data. An isolate provides none of the three. The WebAssembly route works for small files and demonstrates demand. It does not give a developer a database with persistence, limits, or a bill they can predict.

A related suggestion from the thread was to offer DuckDB as a second storage engine inside Durable Objects, next to SQLite. The addressing model is right: one named, single-writer database per tenant. The execution environment is the same isolate, with the same memory ceiling. The design below keeps the addressing and moves execution to native instances.

## What changed outside Cloudflare

Four releases in 2026 moved DuckDB from an embedded library toward a platform other companies build services on.

| Release | What it is | Why it matters here |
|---|---|---|
| [DuckLake 1.0](https://ducklake.select/) (April 2026; 1.1 in October) | A lakehouse format that keeps metadata in a SQL database and data in Parquet. MIT licence. Multi-table ACID transactions, snapshots, time travel, and inlining of small writes into the catalog. | Several processes can read and write one dataset. Small writes do not each create a file, which is the shape of traffic a Worker produces. |
| [Quack](https://duckdb.org/quack/) (announced May 2026) | An HTTP-based client-server protocol for DuckDB with multiple concurrent writers. DuckDB-Wasm can speak it. | DuckDB becomes something a client connects to. The protocol has token authentication, no TLS by default, and a warning against exposing it to the internet, which are the parts Cloudflare is good at supplying. |
| [DuckDB Scales](https://ducklabs.com/news/2026/12/01/duckdb-scales/) (December 1, 2026) | A DuckDB extension that distributes one query across many workers. A coordinator splits the plan into stages; workers exchange intermediate results by writing files to object storage and "never talk to each other directly." | The same SQL dialect at one node and at hundreds. See [distributed execution](#5-distributed-execution-in-one-dialect) for why it cannot be a dependency yet. |
| [Amazon Athena powered by DuckDB](https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/) (preview, December 1, 2026) | DuckDB as Athena's engine in five regions, with Scales underneath. AWS claims queries "up to 2x faster" at "up to 50% less" than Athena version 3. | A hyperscaler now sells managed DuckDB over its own object store. That is Basin SQL's position, taken by a competitor with the engine developers' cooperation. |

[MotherDuck](https://motherduck.com/) is the reference for the managed product:

| Capability | MotherDuck today |
|---|---|
| Isolated compute | A dedicated DuckDB instance per user, customer, or agent, in five sizes from $0.60 per compute-unit hour to $24 per hour. The three smaller sizes start in about 100 ms and scale to zero. |
| Read scaling | Up to 16 eventually consistent read replicas per database |
| Lakehouse | Managed DuckLake (public preview), including customer-owned buckets on S3, R2, GCS, and Azure |
| Data jobs | [Flights](https://motherduck.com/product/flights) (public preview): scheduled Python programs with database access, 0.5 to 4 vCPU, up to 8 hours, billed per second |
| Agents | An MCP server for queries, schemas, and Flights; isolated, read-only compute by default |

Two consequences follow. Isolated compute, managed DuckLake, and data jobs cannot be presented as Cloudflare's differentiators, because MotherDuck ships all three. And R2's free egress is not exclusive leverage, because MotherDuck already reads and writes R2 buckets.

## Strategy

### The bet

> Your application, its analytical data, its data jobs, and its access controls belong to one environment. Moving from a deployed application to useful analytics requires almost no infrastructure assembly.

The experience to build toward is one request:

> "Combine my application events, production database, and billing data. Keep them current. Let me query them from code, a notebook, an agent, or a dashboard."

Today that request requires choosing an ingestion vendor, an orchestrator, a warehouse, a credentials system, and a dashboard host. The proposal is that on Cloudflare it requires none of those choices.

### Where Cloudflare can win

| Advantage | Why it is real |
|---|---|
| **The first-party data is already here.** | Requests, logs, Analytics Engine points, D1 rows, and queue messages originate on Cloudflare. They can land in tables without leaving the account or crossing a vendor boundary. |
| **The access decision is already here.** | Customer-facing analytics is authenticated in the Worker that serves the page. A binding scoped to a tenant removes the token exchange and the second permission system. |
| **Orchestration is already here.** | MotherDuck describes a Flight run as not "a worker pool with a queue or distributed state" and points to Airflow or Prefect for larger workflows. Cloudflare has Workflows, Queues, and Cron Triggers in the same account. |
| **Distribution.** | Every Workers account is one configuration block away from a database. Platforms that host thousands of customer applications can give each one a database the same way they give each one a Worker. |
| **Compute cost.** | At Cloudflare's own list rates, raw container compute costs about half of what a managed job runtime of the same shape costs elsewhere. See [pricing](#pricing). |

### Where Cloudflare should not claim an advantage

| Claim to avoid | Reason |
|---|---|
| "An edge warehouse" | For analytical work, compute placement relative to the data matters more than proximity to the person asking. Many network locations do not make a join faster. The edge contributes authentication, connection termination, and cached results. |
| "Only we have R2" | Other engines, including MotherDuck, already use R2. Cloudflare has to win on the managed experience and total cost. |
| "Agents remove connector maintenance" | Agent-written connectors make the long tail cheaper to start. Schema changes, broken pagination, expired credentials, and unreliable source APIs still need an owner. |
| "A Workers accessory" | If the service is only reachable from Workers it is a feature of the developer platform, not a data business. |

### Non-goals

- Replacing Analytics Engine. It stays the right tool for high-volume, sampled metrics.
- Replacing Basin SQL. It stays the pay-per-scan path over large tables until a distributed engine shares the database's dialect.
- Building a BI tool. Dashboards are applications; Cloudflare already hosts applications.
- Building a transactional database. D1 and Durable Objects cover that.

## Who it is for

| User | Job to be done | What they need that is missing |
|---|---|---|
| A team shipping customer-facing analytics | Show each customer their own usage, revenue, or activity inside the product | Joins, per-tenant isolation, responses fast enough for a page load, a binding |
| A small engineering team | Answer business questions across application events, the production database, and billing | Maintained sources, scheduled transformations, a place to query from a notebook |
| An agent, or fifty of them | Investigate a dataset independently, try transformations, repair a pipeline | A [fork](#forks-many-parallel-analyses) per analysis with its own compute and spending cap, a way to promote the one result worth keeping, tools to deploy and inspect jobs |
| A platform hosting customer applications | Give every customer application analytics without operating a warehouse per customer | Databases created through an API at the scale of Workers for Platforms, with idle cost near zero |
| An application hosted elsewhere | Use Cloudflare as the analytical backend | A standard endpoint, credentials, and no dependency on Workers |

Two scaling problems hide in this table, and they need different answers:

- **Many small independent workloads.** Fifty agents or five thousand tenants need concurrency, isolation, and efficient sharing of the same underlying data.
- **One large workload.** A single enormous join needs distributed execution.

Distributed execution addresses the second problem. It does not replace the first, and the first is where most of this market is.

## The product

### 1. A query binding for what exists

The smallest useful change: let a Worker query Basin SQL through a binding, the way it already queries Analytics Engine.

```ts
const { rows } = await env.LAKE.query(
  "SELECT plan, count(*) AS accounts FROM app.accounts GROUP BY plan",
);
```

Related work at the same cost level:

- Deliver Analytics Engine datasets to Basin tables on request, unsampled and retained past three months.
- Export D1 and Durable Object SQLite tables to Basin on a schedule. (Change data capture from D1 is a separate, larger item; the [Subscriptions proposal](https://github.com/willium/cf-subscriptions) raises it too.)
- Publish latency and concurrency expectations for Basin SQL. Their absence makes it hard to put a query behind a page.

This phase adds no new engine. It removes the most visible gap and tells Cloudflare how much demand exists for querying from application code.

### 2. Basin Databases: managed analytical compute

A database is a named resource with a binding, like D1. Behind it is a native DuckDB process in an isolated instance, attached to tables in R2.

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

| Requirement | Detail |
|---|---|
| Full SQL, including writes | `CREATE TABLE AS`, `INSERT`, `UPDATE`, `DELETE`, views, and the DuckDB function library. This is what makes transformations possible on Cloudflare. |
| Isolation by scope | A scope (a tenant, a user, an agent) gets its own instance. One scope's query cannot slow or read another's. |
| Row and table policies | A scope carries policies the engine enforces, so tenant filtering is not left to string concatenation in application code. |
| Scale to zero, start fast | Idle scopes cost nothing. Small instances must start in roughly the 100 ms that MotherDuck documents, not the 1 to 3 seconds of a container cold start. |
| Workload classes | Interactive queries, batch jobs, and backfills run on separate instances so a backfill cannot degrade a dashboard. |
| Limits and a predictable bill | Per-scope memory, time, and spend ceilings. A runaway agent query stops at its ceiling. |
| Reachable from anywhere | Worker binding, HTTPS SQL API, and a Quack endpoint so any DuckDB client can `ATTACH` the database. Other engines keep using the Iceberg REST catalog. |
| An MCP server | Query, inspect schemas, and manage jobs, with read-only access by default. |

DuckDB is already a documented engine for Basin Catalog, so this phase can run on Iceberg tables and does not depend on DuckLake. Write coverage from DuckDB to the catalog was not tested for this proposal.

### 3. Basin Jobs and Basin Sources: keeping data current

Ingestion is not a peripheral warehouse feature. It determines whether the customer ever gets useful data into the warehouse.

> Running a script is compute. Keeping a dataset reliably current is a product.

The product has two parts.

**Basin Sources** are connectors Cloudflare maintains for the sources most customers share.

| Source | Mechanism |
|---|---|
| D1, Durable Object SQLite | Scheduled export first; change capture later |
| Postgres and MySQL | Through [Hyperdrive](https://developers.cloudflare.com/hyperdrive/): snapshot plus incremental, then logical replication |
| Analytics Engine, Workers logs, Logpush datasets | Direct delivery to tables |
| Billing and SaaS APIs (Stripe first) | Maintained connectors with schema management |
| Object storage in other clouds | Scheduled or event-driven copy into R2 tables |

```sh
# proposed
wrangler basin sources create postgres --hyperdrive prod-db --tables orders,customers --into acme.app
```

**Basin Jobs** are the general runtime for everything else: Python or SQL programs that Cloudflare schedules, runs, and takes responsibility for.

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

| Requirement | Detail |
|---|---|
| Any Python package | `requirements.txt`, including [dlt](https://dlthub.com/) for sources Cloudflare does not maintain |
| Schedules and triggers | Cron, an API call, an R2 or queue event, or the completion of another job |
| Incremental state | A cursor store the platform owns, so a job resumes where it stopped and a retry does not duplicate rows |
| Backfills | Run a job over a historical range on separate compute, without stopping the scheduled runs |
| Atomic publishing | A run's output becomes visible in one commit, or not at all |
| Run history | Logs, row counts, duration, cost, and the table snapshot each run produced |
| Freshness | Each published table has an expected update interval; a late table raises an alert |
| Versions | Each deploy is a version; a run records which version produced it; rollback is one command |
| Agent operation | An agent can write a job, deploy it, read a failed run's logs, and propose a fix. The platform still owns scheduling, retries, and alerts. |

The MotherDuck pages read for this proposal describe scheduling, logs, and versioning for Flights. They show incremental state coming from the dlt library and alerting from a template, and they name backfills as a use without describing a mechanism. Owning those three is where a Cloudflare job runtime can be the more complete product. Workflows already provides durable steps and retries to build them on.

### 4. Managed DuckLake tables

Keep Iceberg. It is what external engines read, and Basin Catalog is generally available. Evaluate adding DuckLake as a second managed table format for three reasons:

| Property | Why it matters on Cloudflare |
|---|---|
| Small writes stay in the catalog | A Worker writes a few rows at a time. In Iceberg each commit is new files and new metadata, and compaction cleans up afterward. DuckLake inlines small batches and writes Parquet later. |
| Multi-table transactions | A job that updates three tables publishes all three or none. |
| Many readers and writers on one dataset | Per-scope instances can share tables without each holding a private copy. |

The customer should work with tables, permissions, and snapshots, not Parquet files and catalog servers.

DuckLake delegates access control to its catalog database and does not support constraints, keys, or indexes. A managed offering would have to supply the permission model itself. Parquet files written by DuckLake are compatible with Iceberg, and DuckLake can copy to Iceberg, so offering both does not strand data.

### 5. Distributed execution in one dialect

Basin SQL is Cloudflare's distributed engine today. It has its own dialect and its own limits, and it does not write. A developer who starts in a Basin Database and outgrows one instance would have to move to a different engine with different SQL.

DuckDB Scales would remove that seam: the same extension-compatible dialect, with a coordinator that also runs the query on a single process and takes whichever finishes first. Its design suits Cloudflare. Workers hold no state between tasks, tasks are idempotent, and all exchange goes through object storage, which on R2 carries no transfer fee between stages.

It cannot be planned around yet:

| Fact | Consequence |
|---|---|
| Available only in Amazon Athena, as a preview | Nobody outside AWS can run it today. |
| Open-source release "planned" for the first half of 2027; licence not stated | The date and the terms are both unconfirmed. |
| Benchmarked with 256 workers of 32 vCPU and 256 GiB on S3 Express One Zone | Cloudflare's default container ceiling is 4 vCPU and 12 GiB, and exchange performance on R2 is unmeasured. |
| "Each query has a fixed cost of a few hundred milliseconds" | It is the wrong tool for small queries, by its authors' description. |

**Recommendation:** ship phases 1 to 4 on single-node compute and Basin SQL. Run an evaluation of Scales on Cloudflare infrastructure when it is released. Do not make any earlier phase depend on it.

## Forks: many parallel analyses

An agent investigating a question does not run one analysis. It tries several, in parallel, and keeps one. Sub-agents do the same underneath it. The unit of work is a fork: a private, writable view of the data that starts from a fixed point, costs nothing to create, and is usually thrown away.

Cloudflare already forks two of the three things an agent works with. The data is the one that is missing.

| What is forked | Cloudflare today |
|---|---|
| Code | [Artifacts](https://developers.cloudflare.com/artifacts/) repositories have `repo.fork()`, described for "forking sessions from a shared baseline, exploring changes in parallel." |
| Agent state | [Sub-agents](https://developers.cloudflare.com/agents/agent-class/sub-agents/) are child Durable Objects with isolated storage, fanned out with `Promise.all`. |
| Analytical data | Nothing. Basin Catalog documents no branches or tags. D1's documentation says Time Travel "does not yet allow you to clone or fork an existing database." |

### Prior art

| System | What a branch covers | Merge back | Conflict unit | Expiry |
|---|---|---|---|---|
| [Iceberg branches](https://iceberg.apache.org/docs/latest/branching/) | One table | Fast-forward | None; one table at a time | Retention per reference |
| [Project Nessie](https://projectnessie.org/) | The whole catalog; a commit can span many tables | Source changes are replayed onto the target | Set per table | Garbage collection with a cutoff per reference |
| [Bauplan](https://docs.bauplanlabs.com/concepts/catalog-and-branches) | The whole catalog: "a pointer to a commit of the whole lake" | Atomic; rejected if a table changed on both sides | "Whole tables" | None. "Nothing removes these branches automatically." |
| [lakeFS](https://docs.lakefs.io/) | An object-store repository | Three-way, with pre-merge hooks | Whole files | Retention per branch |
| [Neon](https://neon.com/docs/introduction/branching) | A Postgres database, copy-on-write | None; reset or restore only | Not applicable | A time-to-live of up to 30 days |
| MotherDuck | A database, by zero-copy clone | None | Not applicable | None |
| DuckLake | No branches. "Branching and clones" is the top-priority item on the 2.0 roadmap, with no release guarantee. | | | |

Three lessons follow from the table:

- **Nobody merges rows.** Every system that merges does it by whole table or whole file. A design should not promise more.
- **Table-level branches are not enough.** An analysis reads several tables and needs them pinned to the same moment. Iceberg branches cover one table each, and a table's schema is shared by all its branches, so a fork cannot try a schema change safely.
- **Branch systems were designed for people.** They assume a few long-lived, named branches that someone remembers to merge or delete. Neon is the exception on expiry, and it has no way to merge back.

Bauplan is the closest existing product to what agents need: catalog-level branches, every write job run in its own transactional branch, and explicit positioning for agents. Its gaps for this use are that branches never expire and that keeping agents off the main branch is a convention, not an enforced permission.

### How agent use differs

| Property | A person with branches | An agent with forks |
|---|---|---|
| Count | A handful | Hundreds per task, nested under sub-agents |
| Lifetime | Days | Minutes |
| Outcome | Most are merged | Most are discarded |
| Naming | Chosen by the author | Derived from the task, so a retry reuses the same fork |
| Cleanup | Manual | Must be automatic |
| Cost control | Trust | A ceiling per fork, divided from the parent's |
| Review | A person reads a diff | A parent agent, or a person, reads a summary that fits in a context window |

### Proposed design

| Rule | Detail |
|---|---|
| **A fork is the default, not an option.** | An agent's connection is a fork. It cannot write to the shared tables because it never holds a handle to them. Nothing depends on the agent remembering to branch. |
| **One fork covers data, compute, and code.** | A fork pins every table to one catalog snapshot, runs on its own instance, and can carry the same name as an Artifacts fork and a sub-agent. |
| **Creating a fork writes one pointer.** | No data or metadata is copied. Fifty forks of the same base share its files and, within a region, a cache of them. |
| **Forks expire.** | Every fork has a time-to-live. Expiry deletes the files only that fork wrote. |
| **Forks carry a budget.** | A fork has ceilings for spend, memory, and time. A child fork's ceiling comes out of its parent's. |
| **Promote, don't merge.** | Promotion publishes chosen tables to the parent in one commit. It is rejected if any of those tables changed on the parent since the fork was taken. |
| **A stale fork is re-run, not reconciled.** | A derived table is a function of code and inputs. If the inputs moved, the fork's recorded statements run again on a new base. |
| **Checks gate promotion.** | Checks are jobs that can fail a promotion. Permission to promote is separate from permission to fork, so a parent agent or a person approves. |
| **Everything worth keeping is a table.** | Temporary state dies with the instance. A fork's durable state is in the catalog, which keeps compute disposable. |
| **A fork explains itself.** | Each fork records its base snapshot, the statements it ran, the tables it read, and its cost. A result can be cited and reproduced from that record. |

```ts
// Proposed. An orchestrating agent tests eight hypotheses against the same snapshot.
const base = env.ANALYTICS_DB.scope({ agent: run.id });

const forks = await Promise.all(
  hypotheses.map((h) => base.fork({ name: h.id, ttl: "2 hours", budget: { usd: 2 } })),
);
await Promise.all(forks.map((fork, i) => fork.query(hypotheses[i].sql)));

const diff = await forks[3].diff();
// { added: ["retention_by_cohort"], changed: [], rows: { retention_by_cohort: 1840 }, cost: { usd: 0.31 } }

await forks[3].promote({ tables: ["retention_by_cohort"], checks: ["keys_not_null"] });
// The other seven expire.
```

The same operations are MCP tools (`fork`, `query`, `diff`, `request_promote`, `discard`). A fork is also addressable in a connection string and in the Iceberg REST path, as Nessie does, so a notebook or an outside engine can open one without new client code.

`diff` returns a summary, not data: tables added, changed, and dropped; schema changes; row counts; a few sample rows on request. A parent agent comparing eight forks reads eight summaries.

### Building it in two stages

| Stage | What a fork can do | What it needs |
|---|---|---|
| **Overlay forks** | Read every table at a pinned snapshot. Create new tables in a namespace private to the fork. Promote by registering those tables in the parent. | Snapshot pinning and private namespaces. Basin Catalog documents snapshots and namespaces, so this should need no catalog changes; it is untested. |
| **Catalog branches** | Also change existing tables and schemas inside the fork. Promote several tables in one atomic commit, with conflicts detected per table. | Catalog-wide commits and named references in Basin Catalog, or branching in DuckLake if 2.0 ships it. |

Most analyses derive new tables from existing ones, so the first stage covers most of the use and does not wait on catalog work. The second stage is needed for agents that repair pipelines, where the change is to an existing table.

The fork interface should be defined by the product, not by the table format. Then the first stage can ship on Iceberg and the second can use whichever catalog supports it first.

### Problems the design has to solve

| Problem | Why it is hard |
|---|---|
| **Storage isolation** | Credentials that Basin Catalog vends "inherit the R2 storage permissions of the token," and those are per bucket. An engine holding them can read and write every object in the bucket. Forks for untrusted agents have to run on managed compute that never hands out storage credentials. |
| **Cleaning up discarded forks** | Basin Catalog's maintenance does not remove files that no snapshot ever referenced. A discarded fork leaves exactly those. Fork expiry needs its own cleanup. |
| **Retention under forks** | Snapshot expiration and compaction on the parent must not delete files a live fork has pinned. A short default time-to-live bounds how long that holds storage. |
| **Reads that went stale** | Rejecting a promotion when its output tables changed is simple. Deciding what to do when its input tables changed is a policy choice: warn, reject, or re-run. Recording what each fork read makes any of the three possible. |
| **Forking a running analysis** | Container snapshots capture the filesystem, not memory or processes, and are in beta. A fork taken mid-analysis starts a new instance and re-reads its tables. That is acceptable only if starting an instance is fast. |
| **Many small instances** | Hundreds of forks at once is the fast-start problem from [Basin Databases](#2-basin-databases-managed-analytical-compute), multiplied. |

## Design

### Architecture

| Layer | Built on | Responsibility |
|---|---|---|
| Storage | R2 | Parquet data files; no transfer fees between compute and storage or out to other engines |
| Catalog | Basin Catalog (Iceberg); a managed DuckLake catalog (proposed) | Tables, snapshots, permissions, maintenance |
| Interactive compute | Native DuckDB in isolated instances, addressed like Durable Objects | One instance per scope; local cache of hot data; scale to zero |
| Batch compute | The same instances in a separate pool | Jobs, backfills, and exploratory work |
| Distributed compute | Basin SQL now; a same-dialect engine later | Scans and joins larger than one instance |
| Control | Workflows, Cron Triggers, Queues, Secrets | Schedules, retries, job state, credentials |
| Access | Worker binding, HTTPS, Quack, Iceberg REST, MCP | Authentication, policy, connection termination, result caching |

### Design decisions

| Question | Proposed decision | Reasoning |
|---|---|---|
| Which engine? | DuckDB, run natively | Cloudflare's own analytics run on ClickHouse, which suits shared clusters with fixed schemas. The gap is the opposite shape: many small isolated databases with full SQL over open table formats that cost nothing when idle. An embedded engine fits that shape, and its ecosystem (DuckLake, Quack, Scales) is where the releases are happening. |
| Where does compute run? | In the region of the bucket | Throughput between compute and storage decides query time. The request still enters at the nearest location, where authentication and cached results are served. |
| How is a database addressed? | By name and scope, like a Durable Object | Containers are already reached through Durable Objects. A scope maps to one instance, which gives single-writer semantics and a place to keep a warm cache. |
| How do instances start fast? | A warm pool and snapshot restore for small sizes | A 1 to 3 second cold start is acceptable for a job and not for a dashboard. This is new infrastructure work. |
| What do scopes share? | Tables in R2, through the catalog. Not processes or memory. | Isolation is the product. Sharing happens at the storage layer, where snapshots make it safe. |
| How do agents explore safely? | Every agent connection is a [fork](#forks-many-parallel-analyses): pinned to one snapshot, writable only in private, with a spend ceiling and an expiry. Results reach shared tables by promotion. | Fifty agents need to be unable to damage shared tables or the bill, without relying on each one to ask for a branch. |
| One SQL surface or two? | DuckDB's dialect for databases and jobs. Basin SQL stays a separate, explicit endpoint. | Routing a query silently between engines with different dialects produces errors that depend on data size. Convergence waits for a distributed engine that shares the dialect. |
| Where does the DuckLake catalog live? | Unresolved | See below. |
| Does the edge do anything? | Yes: it caches results and terminates connections | A dashboard query repeated by a thousand viewers should run once. That is a cache problem, and Cloudflare has a cache. |

### The open design problem: hosting the DuckLake catalog

DuckLake needs an ACID SQL database for its metadata: PostgreSQL, MySQL, SQLite, or DuckDB. Cloudflare's databases are D1 and Durable Object SQLite, and neither is reachable as a file or a wire protocol from a DuckDB process in a container.

| Option | For | Against |
|---|---|---|
| A DuckDB catalog server per lake, reached over Quack | Stays inside the DuckDB ecosystem; DuckLake documents this deployment | Needs durable disk for the catalog, which container instances do not have by default |
| An adapter that stores catalog tables in a Durable Object | Durable, single-writer, already replicated | New code in the critical path of every query; 10 GB per object |
| The customer's Postgres through Hyperdrive | No new storage system | Not managed; the customer operates the catalog |

The first option is the likeliest starting point and depends on durable storage for instances. This should be settled by a prototype before DuckLake is committed to a roadmap.

### What Cloudflare would have to build

| Need | Today | Gap |
|---|---|---|
| Memory-heavy instance shapes | 12 GiB default maximum, "can be increased" | Analytical instances at 32 GiB and above as a standard offering |
| Fast local disk that survives a restart | Ephemeral disk; snapshots in beta, capped at 20 GB | A cache volume, so a restarted instance does not re-read R2 |
| Sub-second start for small instances | 1 to 3 seconds | Warm pools or snapshot restore |
| Policy enforcement in the engine | None | Row and table policies bound to a scope |
| A job control plane | Workflows, Cron Triggers, Secrets as separate products | State, backfills, publishing, freshness, and run history as one resource |
| Connector operations | None | A team that owns connectors when a source changes its API |

The last row is a staffing decision as much as an engineering one.

## Pricing

Three meters, each matching how the work is used:

| Lane | Meter | Comparable |
|---|---|---|
| Interactive and batch compute | Instance size × seconds, zero when idle | MotherDuck instances, billed per second |
| Distributed scans | Bytes scanned | Basin SQL at $2.50 per TB |
| Sources | Rows or bytes delivered | Basin Pipelines sinks at $0.03 to $0.06 per GB |

Storage stays at R2 rates, and catalog operations at Basin Catalog rates.

A rough check on compute margin, using list prices and the one MotherDuck product that publishes its instance shapes:

| Shape | Raw compute at Cloudflare Containers rates | MotherDuck Flights (US) |
|---|---|---|
| 2 vCPU, 16 GB | $0.29 per hour | $0.60 per hour |
| 4 vCPU, 32 GB | $0.58 per hour | $1.20 per hour |

The Cloudflare figures apply the published per-unit rates ($0.000020 per vCPU-second, $0.0000025 per GiB-second) to shapes that Containers does not offer today, and exclude disk and included usage. The Flights figures are for a managed product. The comparison shows only that a managed service priced at or below MotherDuck's would leave about half the price to cover the service. MotherDuck does not publish vCPU or memory for its query instances, so the interactive lane cannot be compared this way.

Analytics Engine's pricing page still says usage is not billed. A product that depends on customers moving heavier work from Analytics Engine to a paid database should expect that comparison.

## Phases

| Phase | Ships | Depends on | What it tests |
|---|---|---|---|
| 1. Close the gaps | Basin SQL Worker binding; Analytics Engine and D1 delivery to Basin tables; published Basin SQL performance expectations | Nothing new | Whether developers want to query analytical data from application code |
| 2. Databases | Basin Databases on Iceberg tables: binding, scopes, HTTPS and Quack endpoints, MCP server, overlay forks | Larger instances, cache disk, fast start | Whether per-tenant DuckDB on Cloudflare is fast and cheap enough for customer-facing use, and whether agents use forks when they are the default |
| 3. Jobs and sources | Basin Jobs; Sources for D1, Postgres, MySQL, and Stripe; checks that gate promotion | Phase 2 compute; a connector team | Whether customers will trust Cloudflare to keep data current |
| 4. Lakehouse | Managed DuckLake, sharing between accounts, catalog branches | A catalog host; catalog-wide commits | Whether inlining and transactions measurably improve small-write workloads over Iceberg |
| 5. Scale-out | Same-dialect distributed execution | DuckDB Scales' release and licence, or an alternative | Whether one dialect can cover a page-load query and a 100 TB join |

Phases 2 and 3 can overlap. Phase 3 should not wait for phase 4: sources are what make the database useful, and they work on Iceberg tables.

### Measures of success

These are proposed targets to validate, not measurements.

| Measure | Target |
|---|---|
| Time from a deployed Worker to a first query joining two sources | Under 10 minutes, with no service outside Cloudflare |
| Warm interactive query on a small scope | Fast enough to sit behind a page load without a loading state |
| Idle cost of a tenant database | Storage only |
| Freshness of a maintained source | A stated interval per source, with an alert when it is missed |
| Share of new Workers projects that create a database | The adoption measure for the starting market |
| Share of database traffic from outside Workers | The measure of whether this is a data business |

## Risks and open questions

| Risk | Why it matters | What would reduce it |
|---|---|---|
| **Instance limits and cold starts** | A 12 GiB instance that takes seconds to start is not competitive with a 100 ms start elsewhere. | Phase 2 is gated on infrastructure work. Measure before announcing. |
| **Ingestion is an operations business** | Connectors break when sources change. An unmaintained connector is worse than none. | Start with a short list Cloudflare can staff. Use the job runtime and dlt for the rest. |
| **Dependence on one upstream** | DuckDB, DuckLake, and Quack come from the same small group, which now also works with AWS and MotherDuck. | The core projects are MIT licensed and tables stay in open formats. Scales is the exception until its terms are published. |
| **Two engines** | Basin SQL and a DuckDB database overlap, and customers will ask which to use. | State the rule plainly: Basin SQL for pay-per-scan over large tables, a database for everything interactive or anything that writes. |
| **Competing with partners** | MotherDuck supports R2 today and brings storage revenue. | Keep R2 and the Iceberg catalog fully open to outside engines. The claim is a better integrated experience, not exclusivity. |
| **The catalog host** | Managed DuckLake has no obvious home for its metadata. | Prototype before committing. |
| **Forks that leak storage or isolation** | Discarded forks leave files that current maintenance does not remove, and vended storage credentials are not scoped below the bucket. | Expiry with its own cleanup; forks for agents only on managed compute. |
| **Starting-market ceiling** | If only Workers applications use it, the business is small. | Ship the external endpoints in phase 2, not later. |

Open questions for customer discovery:

1. Do teams building customer-facing analytics on Workers want isolation per tenant, or a shared database with row policies? The cost profiles differ.
2. Which three sources, after the production database and billing, do small teams need first?
3. Will platforms hosting customer applications pay per database, per query, or as part of a platform fee?
4. How much do teams outside Workers value having no transfer fees against having compute next to their existing cloud?
5. When an agent's fork is stale at promotion, do teams want a warning, a rejection, or an automatic re-run?

## What is and is not verified

Nothing in this proposal has been built or measured.

**Read from vendor documentation on 2026-12-05:**

- Cloudflare limits, status, and pricing for Analytics Engine, Basin Pipelines, Basin Catalog, Basin SQL, D1, Durable Objects, Containers, Workers, and K2.
- MotherDuck's instance sizes, pricing, read scaling, managed DuckLake, Flights, and MCP server.
- DuckLake 1.0 and 1.1, Quack, and DuckDB Scales, from the projects' own announcements.
- The Amazon Athena announcement.
- Branching in Iceberg, Project Nessie, lakeFS, Bauplan, Neon, MotherDuck, and DuckLake, and forking in Cloudflare Artifacts, D1, Durable Objects, Containers, and the Agents SDK.

**Gaps and conflicts in those sources:**

| Item | State |
|---|---|
| Whether Basin Catalog accepts Iceberg table branches or multi-table commits | Neither is documented. Not tested. The overlay-fork stage assumes snapshot pinning and private namespaces work, which is also untested. |
| How Nessie detects merge conflicts | Its SQL reference sets merge behaviour per table; the pages read do not describe detection itself |
| Nessie's licence and its governance in 2026 | Not on the pages read |
| The Iceberg branching page and Nessie's SQL and REST pages | Read through a summarizing fetch, not verbatim. The prior-art table relies on them for Iceberg's fast-forward, per-reference retention, and shared schema, and for Nessie's branch-in-the-path addressing. No syntax from them is quoted here. |
| Whether Artifacts supports merge | Named as a use case; no merge operation appears in the API pages read |
| Basin SQL latency, concurrency, time limit, and result-size limit | Not documented on the pages read |
| Analytics Engine billing | The pricing page says usage is not yet billed. That page was last modified in April 2026 and may be out of date. |
| Whether Cloudflare offers any managed Postgres | Not checked beyond Hyperdrive, which connects to databases hosted elsewhere |
| Basin Catalog access control and D1 read replication | Pages not read |
| DuckDB Scales licence, cost, and behaviour outside AWS | Not stated by its authors |
| Quack's production release and licence | The announcement planned a production release with DuckDB 2.0; neither that nor a licence was confirmed on the pages read |
| DuckLake engines other than DuckDB | Apache DataFusion only, per the project's blog; read or write coverage not stated |
| MotherDuck Flights plan availability | The product page and the documentation disagree on whether Flights run on every plan |
| MotherDuck Flights launch date, retry policy, and secrets handling | Not on the pages read |

**Vendor claims repeated here without independent testing:** Athena's "2x faster" and "50% less"; the DuckDB Scales TPC-H results; MotherDuck's start-up times.

**Unmeasured assumptions the proposal rests on:**

- DuckDB on Cloudflare instances reading R2 performs well enough for interactive use.
- DuckDB can write to Basin Catalog's Iceberg tables with the coverage that transformations and jobs need.
- Small instances can be made to start in about 100 ms.
- DuckLake inlining improves small-write workloads enough to justify a second table format.
- The compute margin in [pricing](#pricing) survives real utilization.
- Agents given forks by default produce better or cheaper analyses than agents sharing one read-only connection. This is the premise of the forks section and has not been tested.

## Sources

| Topic | Link |
|---|---|
| Basin | [Overview](https://developers.cloudflare.com/basin/), [Pipelines](https://developers.cloudflare.com/basin-pipelines/), [Catalog](https://developers.cloudflare.com/basin-catalog/), [SQL limitations](https://developers.cloudflare.com/basin-sql/reference/limitations-best-practices/) |
| Analytics Engine | [Limits](https://developers.cloudflare.com/analytics/analytics-engine/limits/), [SQL statements](https://developers.cloudflare.com/analytics/analytics-engine/sql-reference/statements/), [pricing](https://developers.cloudflare.com/analytics/analytics-engine/pricing/) |
| Containers | [Limits](https://developers.cloudflare.com/containers/platform/limits/), [pricing](https://developers.cloudflare.com/containers/platform/pricing/) |
| DuckDB | [Scales announcement](https://duckdb.org/2026/12/01/duckdb-scales.html), [Scales architecture](https://ducklabs.com/news/2026/12/01/duckdb-scales/), [Quack](https://duckdb.org/quack/), [Quack protocol post](https://duckdb.org/2026/05/12/quack-remote-protocol.html) |
| DuckLake | [Overview](https://ducklake.select/), [FAQ](https://ducklake.select/faq.html), [1.1 release](https://ducklake.select/2026/10/21/ducklake-11/) |
| MotherDuck | [Flights](https://motherduck.com/product/flights), [Flights concepts](https://motherduck.com/docs/concepts/flights/), [pricing](https://motherduck.com/product/pricing/), [instance sizes](https://motherduck.com/docs/about-motherduck/billing/duckling-sizes/), [DuckLake](https://motherduck.com/docs/integrations/file-formats/ducklake/) |
| Amazon Athena | [Announcement](https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/) |
| Branching prior art | [Nessie](https://projectnessie.org/guides/about/), [Iceberg branching](https://iceberg.apache.org/docs/latest/branching/), [lakeFS internals](https://docs.lakefs.io/concepts/internals/), [Bauplan branches](https://docs.bauplanlabs.com/concepts/catalog-and-branches), [Neon branch expiration](https://neon.com/docs/guides/branch-expiration), [MotherDuck `CREATE DATABASE`](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/create-database), [DuckLake roadmap](https://ducklake.select/roadmap.html) |
| Cloudflare forking | [Artifacts](https://developers.cloudflare.com/artifacts/), [sub-agents](https://developers.cloudflare.com/agents/agent-class/sub-agents/), [D1 Time Travel](https://developers.cloudflare.com/d1/reference/time-travel/), [Container snapshots](https://developers.cloudflare.com/containers/guides/snapshots/), [Basin Catalog access control](https://developers.cloudflare.com/basin-catalog/platform/role-based-access-control/) |
| Related proposal | [Cloudflare Subscriptions](https://github.com/willium/cf-subscriptions) |
