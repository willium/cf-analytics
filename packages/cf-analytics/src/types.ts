/** Shapes shared by the engine and the client. Everything here crosses the wire as JSON. */

export type Value = string | number | boolean | null;
export type Params = ReadonlyArray<unknown> | Readonly<Record<string, unknown>>;
export type Row = Record<string, unknown>;

/** Variables a scope carries. Row policies read them as `$name`. */
export type ScopeVars = Record<string, string | number | boolean>;

/**
 * `read`: query through row policies, fork, and write privately inside forks.
 * `write`: the same, and may promote a fork's tables into shared tables.
 * A scope never writes shared tables directly; promotion is the only path.
 */
export type Access = "read" | "write";

export interface Column {
  name: string;
  type: string;
}

export interface QueryResult<T = Row> {
  columns: Column[];
  rows: T[];
  stats: {
    /** Wall time the engine spent on the statement(s). */
    ms: number;
    /** Catalog snapshot the query read: the pinned base for a fork, the current one otherwise. */
    snapshot: number;
    /** Rows changed by an INSERT, UPDATE, DELETE or CREATE TABLE AS. */
    changed?: number;
  };
}

/** A duration such as "2 hours", "30 minutes", "1 day", or a number of milliseconds. */
export type Duration = string | number;

export interface Budget {
  /** Compute-seconds: wall time of the statements the fork runs. The prototype's stand-in for spend. */
  seconds: number;
}

export interface ForkOptions {
  /** Existing shared catalog snapshot for a batch of top-level forks. */
  snapshot?: number;
  /** Derived from the task. Opening the same name again under the same scope or parent returns the same fork. */
  name: string;
  /** Default "1 hour". A child cannot outlive its parent. */
  ttl?: Duration;
  /** A child's budget is deducted from its parent's. Without one, a child spends its parent's directly. */
  budget?: Budget;
}

export type ForkStatus = "open" | "promoted" | "discarded" | "expired";

export interface ForkInfo {
  id: string;
  name: string;
  /** Parent fork id, or null when the parent is the shared tables. */
  parent: string | null;
  scope: ScopeVars | null;
  access: Access | "admin";
  /** The catalog snapshot every table is pinned to. */
  base: number;
  status: ForkStatus;
  createdAt: string;
  expiresAt: string;
  /** Tables the fork can read: pinned tables plus its own. */
  tables: string[];
  budget: { seconds: number | null; spent: number; remaining: number | null };
  /** Set by `request_promote`: what the fork's holder asked an approver to publish. */
  requested?: { tables?: string[]; checks?: string[]; at: string };
  /** Present once the fork is closed. */
  promoted?: { snapshot: number; tables: string[]; target: string };
  filesRemoved?: number;
}

export interface Diff {
  base: number;
  /** Tables the fork created that the parent did not have at `base`. */
  added: string[];
  /** Tables the fork replaced with its own copy. */
  changed: string[];
  /** Always empty for overlay forks: a fork cannot drop a table it does not own. */
  dropped: string[];
  rows: Record<string, number>;
  schema: Record<string, Column[]>;
  /** Parent tables the fork's statements read. */
  read: string[];
  /** Tables in `read` that changed on the parent after `base`. */
  stale: string[];
  /** Tables in `added` or `changed` that also changed on the parent after `base`. Promotion would be rejected. */
  conflicts: string[];
  cost: { seconds: number };
  statements: number;
  samples?: Record<string, Row[]>;
}

export type OnStale = "reject" | "rerun" | "allow";

export interface PromoteOptions {
  /** Default: every table the fork created or replaced. */
  tables?: string[];
  /** Named checks that must each return zero rows, run inside the fork. */
  checks?: string[];
  /** What to do when a table the fork read changed on the parent. Default "reject". */
  onStale?: OnStale;
}

export interface PromoteResult {
  fork: string;
  /** "main" or the parent fork's id. */
  target: string;
  /** The one catalog snapshot that contains every promoted table. */
  snapshot: number;
  /** The base the promoted tables were computed from (a new one after a re-run). */
  base: number;
  tables: string[];
  checks: string[];
  /** True when stale inputs caused the recorded statements to be re-executed on a new base. */
  rerun: boolean;
  /** Stale inputs that were tolerated (`onStale: "allow"`). */
  stale: string[];
  cost: { seconds: number };
}

export interface StatementRecord {
  seq: number;
  /** Increases each time the fork is re-run on a new base. */
  generation: number;
  sql: string;
  params?: unknown;
  kind: string;
  /** Parent tables this statement read. */
  read: string[];
  ms: number;
  rows: number;
  at: string;
  /** True when the statement was re-executed by a re-run and not sent by the client. */
  replay?: boolean;
  error?: string;
}

export interface ForkLog {
  fork: ForkInfo;
  statements: StatementRecord[];
  read: string[];
  cost: { seconds: number };
  snapshots: { base: number; promoted?: number };
}

export interface SnapshotInfo {
  id: number;
  time: string;
  /** DuckLake's change map, with table ids replaced by `schema.table`. */
  changes: Record<string, string[]>;
  author?: string;
  message?: string;
}

export interface CheckFailure {
  check: string;
  rows?: Row[];
  error?: string;
}

export type RunStatus = "running" | "succeeded" | "failed";
export type RunKind = "manual" | "scheduled" | "backfill";

export interface RunRecord {
  id: string;
  job: string;
  kind: RunKind;
  status: RunStatus;
  range?: { from: string; to: string };
  /** The scheduled minute this run was started for. */
  slot?: string;
  startedAt: string;
  finishedAt?: string;
  ms?: number;
  /** Rows in the tables this run published. */
  rows: number;
  published: string[];
  /** The catalog snapshot that contains the published tables and the state change. */
  snapshot?: number;
  cost: { seconds: number };
  fork?: string;
  error?: string;
}

export interface Freshness {
  table: string;
  job: string;
  /** When the owning job last finished a successful run, or null if it never has. */
  lastPublished: string | null;
  snapshot: number | null;
  /** The job's stated interval. */
  expected: string;
  late: boolean;
}
