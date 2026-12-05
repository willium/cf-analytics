/**
 * The engine: one DuckDB process over one DuckLake catalog, standing in for the instance a managed
 * service would run. It owns scopes (row policies), overlay forks, checks, and the storage jobs need.
 *
 * Layout under `dataDir`:
 *   catalog.ducklake   DuckLake metadata (snapshots, tables, files)
 *   data/              Parquet files, one directory per schema; a fork's files are under data/fork_<id>/
 *   control.duckdb     fork records, statement logs, policies, checks, run history
 *
 * Job state lives in the lake (`lake.cf_meta.job_state`) so that it commits in the same catalog
 * snapshot as the tables a run publishes.
 */
import type { DuckDBInstance } from "@duckdb/node-api";
import { existsSync, mkdirSync, readdirSync, rmSync } from "node:fs";
import { join, resolve, sep } from "node:path";
import { AnalyticsError } from "../errors.ts";
import type {
  Access, CheckFailure, Column, Diff, ForkInfo, ForkLog, ForkStatus, Freshness, OnStale, Params, PromoteResult,
  QueryResult, Row, RunKind, RunRecord, ScopeVars, SnapshotInfo, StatementRecord,
} from "../types.ts";
import { ident, parseDuration } from "../util.ts";
import { Gate, Session, loadDuckLake, openInstance, quote, sqlError, type Executed } from "./duck.ts";
import { guard, splitStatements, tablesReferenced, tokenize, type Statement } from "./sql.ts";

const MD = "__ducklake_metadata_lake";
const READ_KINDS = new Set(["SELECT", "EXPLAIN"]);
const FORK_KINDS = new Set(["SELECT", "EXPLAIN", "CREATE", "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "MERGE_INTO"]);
/** The unscoped handle may run anything except statements that would change the shared connection itself. */
const ADMIN_DENIED = new Set(["TRANSACTION", "ATTACH", "DETACH", "SET", "VARIABLE_SET", "LOAD", "COPY_DATABASE"]);
const MAX_SCOPE_SESSIONS = 64;

export interface EngineOptions {
  dataDir: string;
  /** Milliseconds since the epoch. Injectable so tests can expire forks and age tables. */
  now?: () => number;
  /** Path to `ducklake.duckdb_extension`. See `loadDuckLake` for the fallbacks. */
  extensionPath?: string;
}

interface ForkRecord {
  id: string;
  name: string;
  parent: string | null;
  scope: ScopeVars | null;
  access: Access | "admin";
  base: number;
  /** Private schema in the lake: `fork_<id>`. Created on first use, so opening a fork writes nothing to the catalog. */
  schema: string;
  materialized: boolean;
  /** Visible table -> the SELECT its pinned view runs. Kept so a restarted engine can rebuild the views. */
  pins: Record<string, string>;
  /** Tables hidden because their row policy needs a variable the scope lacks. */
  hidden: Record<string, string>;
  status: ForkStatus;
  createdAt: number;
  expiresAt: number;
  budget: number | null;
  spent: number;
  /** Spend by children that have no budget of their own, plus what budgeted children used before they closed. */
  childSpent: number;
  /** Budget carved out for open children. */
  allocated: number;
  generation: number;
  seq: number;
  statements: number;
  read: string[];
  /** A child fork promoted tables into this fork. Its own statement log no longer reproduces it. */
  received: boolean;
  requested?: ForkInfo["requested"];
  promoted?: ForkInfo["promoted"];
  final?: Diff;
  filesRemoved?: number;
}

interface ScopeSession {
  schema: string;
  session: Session;
  /** Policy version and catalog schema version the views were built for. */
  built: string;
  views: Set<string>;
  hidden: Record<string, string>;
  used: number;
}

interface JobCommit {
  name: string;
  /** Keys to set in the same catalog snapshot as the promoted tables. */
  state: Record<string, unknown>;
}

const round = (seconds: number) => Math.round(seconds * 1000) / 1000;
const iso = (ms: number) => new Date(ms).toISOString();
const literal = (value: string | number | boolean) =>
  typeof value === "string" ? quote(value) : typeof value === "boolean" ? (value ? "TRUE" : "FALSE") : String(Number(value));

function walk(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) =>
    entry.isDirectory() ? walk(join(dir, entry.name)) : [join(dir, entry.name)],
  );
}

export class Engine {
  readonly dataDir: string;
  private now: () => number;
  private extensionPath: string | undefined;
  private instance!: DuckDBInstance;
  /** Internal work: control tables, catalog metadata, fork schemas, pinned views. */
  private sys!: Session;
  /** The unscoped handle's statements and every promotion commit. Holding its lock serializes writes to shared tables. */
  private admin!: Session;
  private forks = new Map<string, ForkRecord>();
  private sessions = new Map<string, Promise<Session>>();
  private own = new Map<string, Map<string, string>>();
  private scopes = new Map<string, Promise<ScopeSession>>();
  private families = new Map<string, Gate>();
  private creating = new Gate();
  private startingJob = new Gate();
  private policies: Record<string, string> = {};
  private checks: Record<string, string> = {};
  private counters = { fork: 0, run: 0, policy: 0, scope: 0 };

  private constructor(options: EngineOptions) {
    this.dataDir = resolve(options.dataDir);
    this.now = options.now ?? Date.now;
    this.extensionPath = options.extensionPath;
  }

  static async open(options: EngineOptions): Promise<Engine> {
    const engine = new Engine(options);
    await engine.start();
    return engine;
  }

  private async start(): Promise<void> {
    mkdirSync(join(this.dataDir, "data"), { recursive: true });
    this.instance = await openInstance();
    this.sys = new Session(await this.instance.connect());
    await loadDuckLake(this.sys, this.extensionPath);
    await this.sys.rows(`ATTACH ${quote(`ducklake:${join(this.dataDir, "catalog.ducklake")}`)} AS lake (DATA_PATH ${quote(join(this.dataDir, "data") + sep)})`);
    await this.sys.rows(`ATTACH ${quote(join(this.dataDir, "control.duckdb"))} AS ctl`);
    for (const ddl of [
      "CREATE TABLE IF NOT EXISTS ctl.kv (key VARCHAR PRIMARY KEY, value VARCHAR)",
      "CREATE TABLE IF NOT EXISTS ctl.forks (id VARCHAR PRIMARY KEY, doc VARCHAR)",
      "CREATE TABLE IF NOT EXISTS ctl.statements (fork VARCHAR, seq INTEGER, doc VARCHAR)",
      "CREATE TABLE IF NOT EXISTS ctl.runs (id VARCHAR PRIMARY KEY, job VARCHAR, seq INTEGER, slot VARCHAR, doc VARCHAR)",
      "CREATE SCHEMA IF NOT EXISTS lake.cf_meta",
      "CREATE TABLE IF NOT EXISTS lake.cf_meta.job_state (job VARCHAR, key VARCHAR, value VARCHAR)",
    ]) await this.sys.rows(ddl);
    this.admin = new Session(await this.instance.connect());
    await this.admin.rows("USE lake.main");

    for (const { key, value } of await this.sys.rows<{ key: string; value: string }>("SELECT key, value FROM ctl.kv")) {
      if (key === "policies") this.policies = JSON.parse(value);
      else if (key === "checks") this.checks = JSON.parse(value);
      else if (key === "counters") this.counters = { ...this.counters, ...JSON.parse(value), scope: 0 };
    }
    for (const { doc } of await this.sys.rows<{ doc: string }>("SELECT doc FROM ctl.forks")) {
      const fork = JSON.parse(doc) as ForkRecord;
      this.forks.set(fork.id, fork);
      // The pinned views live in DuckDB's in-memory catalog, so a restart rebuilds them from the record.
      if (fork.status === "open") await this.createPins(fork);
    }
  }

  async close(): Promise<void> {
    for (const session of await Promise.all(this.sessions.values())) session.close();
    for (const scope of await Promise.all(this.scopes.values())) scope.session.close();
    this.sessions.clear();
    this.scopes.clear();
    this.admin.close();
    this.sys.close();
    this.instance.closeSync();
  }

  // ───────────────────────────── catalog ─────────────────────────────

  private async current(): Promise<{ snapshot: number; schemaVersion: number }> {
    const [row] = await this.sys.all<{ snapshot: number; schemaVersion: number }>(
      `SELECT snapshot_id AS snapshot, schema_version AS "schemaVersion" FROM ${MD}.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1`,
    );
    return row!;
  }

  /** The current catalog snapshot id. Ids are catalog-wide: a write in any schema, including a fork's, advances them. */
  async snapshot(): Promise<number> {
    return (await this.current()).snapshot;
  }

  private async tablesAt(schema: string, snapshot: number): Promise<string[]> {
    const rows = await this.sys.all<{ name: string }>(
      `SELECT t.table_name AS name FROM ${MD}.ducklake_table t JOIN ${MD}.ducklake_schema s ON s.schema_id = t.schema_id
        WHERE s.schema_name = $1 AND t.begin_snapshot <= $2 AND (t.end_snapshot IS NULL OR t.end_snapshot > $2)
          AND s.begin_snapshot <= $2 AND (s.end_snapshot IS NULL OR s.end_snapshot > $2)
        ORDER BY 1`,
      [schema, snapshot],
    );
    return rows.map((r) => r.name);
  }

  /** Snapshots after `since`, with DuckLake's table ids resolved to `schema.table`. */
  async snapshots(args: { since?: number } = {}): Promise<SnapshotInfo[]> {
    const [snaps, tables] = await this.sys.lock(async () => [
      await this.sys.rows<{ id: number; time: string; changes: Array<{ key: string; value: string[] }>; author: string | null; message: string | null }>(
        `SELECT snapshot_id AS id, snapshot_time::VARCHAR AS time, changes, author, commit_message AS message
           FROM lake.snapshots() WHERE snapshot_id > $1 ORDER BY snapshot_id`,
        [args.since ?? -1],
      ),
      await this.sys.rows<{ id: number; name: string }>(
        `SELECT DISTINCT t.table_id AS id, s.schema_name || '.' || t.table_name AS name
           FROM ${MD}.ducklake_table t JOIN ${MD}.ducklake_schema s ON s.schema_id = t.schema_id`,
      ),
    ] as const);
    const names = new Map(tables.map((t) => [String(t.id), t.name]));
    return snaps.map((snap) => ({
      id: snap.id,
      time: snap.time,
      changes: Object.fromEntries(
        snap.changes.map(({ key, value }) => [key, value.map((v) => (/^\d+$/.test(v) && !key.startsWith("schemas_") ? names.get(v) ?? v : v))]),
      ),
      ...(snap.author ? { author: snap.author } : {}),
      ...(snap.message ? { message: snap.message } : {}),
    }));
  }

  /** Tables in `schema` that were created, written, altered or dropped after `snapshot`, with the first snapshot that did so. */
  private async changedSince(schema: string, snapshot: number): Promise<Map<string, number>> {
    const changed = new Map<string, number>();
    for (const snap of await this.snapshots({ since: snapshot })) {
      for (const [key, values] of Object.entries(snap.changes)) {
        if (key.startsWith("schemas_")) continue;
        for (const value of values) {
          const dot = value.indexOf(".");
          if (dot > 0 && value.slice(0, dot) === schema && !changed.has(value.slice(dot + 1))) changed.set(value.slice(dot + 1), snap.id);
        }
      }
    }
    return changed;
  }

  // ───────────────────────────── admin ─────────────────────────────

  /** Unscoped SQL against the shared tables. One call is one or more autocommitted statements. */
  async query(sql: string, params?: Params): Promise<QueryResult> {
    return this.admin.lock(async () => this.runAll(this.admin, sql, params, "admin", (await this.current()).snapshot));
  }

  private async runAll(session: Session, sql: string, params: Params | undefined, mode: "admin" | "read", snapshot: number): Promise<QueryResult> {
    const statements = this.split(sql, params);
    const started = performance.now();
    let last!: Executed;
    for (const statement of statements) {
      if (mode === "read") guard(statement.tokens, "read");
      last = await session.execute(statement.text, params, mode === "read" ? READ_KINDS : undefined, mode === "admin" ? ADMIN_DENIED : undefined);
    }
    return { columns: last.columns, rows: last.rows, stats: { ms: round(performance.now() - started), snapshot, changed: last.changed } };
  }

  private split(sql: string, params: Params | undefined): Statement[] {
    const statements = splitStatements(sql);
    if (statements.length === 0) throw new AnalyticsError("bad_request", "empty statement");
    if (params && statements.length > 1) throw new AnalyticsError("bad_request", "parameters need a single statement");
    return statements;
  }

  private async saveKv(key: "policies" | "checks" | "counters"): Promise<void> {
    await this.sys.all("INSERT OR REPLACE INTO ctl.kv VALUES ($1, $2)", [key, JSON.stringify(this[key])]);
  }

  /** A row policy: a predicate over the table's columns. `$name` is filled from the scope's variables. */
  async setPolicy(table: string, predicate: string | null): Promise<void> {
    if (predicate) this.policies[table] = predicate;
    else delete this.policies[table];
    this.counters.policy++;
    await this.saveKv("policies");
    await this.saveKv("counters");
  }

  /** A named check: SQL that must return zero rows for a promotion to go ahead. */
  async defineCheck(name: string, sql: string): Promise<void> {
    this.checks[name] = sql.trim().replace(/;\s*$/, "");
    await this.saveKv("checks");
  }

  // ───────────────────────────── scopes ─────────────────────────────

  /**
   * The SELECT behind each view a scope sees: every table in `main` at `snapshot`, with its row
   * policy applied. `pinned` adds DuckLake's `AT (VERSION => n)`, which is what makes a fork a fork.
   */
  private async viewsFor(scope: ScopeVars | null, snapshot: number, pinned: boolean): Promise<Pick<ForkRecord, "pins" | "hidden">> {
    const pins: Record<string, string> = {};
    const hidden: Record<string, string> = {};
    for (const table of await this.tablesAt("main", snapshot)) {
      let select = `SELECT * FROM lake.main.${ident(table)}${pinned ? ` AT (VERSION => ${snapshot})` : ""}`;
      const policy = scope && this.policies[table];
      if (policy) {
        let missing: string | undefined;
        const tokens = tokenize(policy);
        let predicate = policy;
        for (const token of tokens.filter((t) => t.kind === "param").reverse()) {
          const value = scope[token.text.slice(1)];
          if (value === undefined) missing = token.text;
          else predicate = predicate.slice(0, token.start) + literal(value) + predicate.slice(token.end);
        }
        if (missing) {
          hidden[table] = `its row policy needs ${missing}, which this scope does not carry`;
          continue;
        }
        select += ` WHERE ${predicate}`;
      }
      pins[table] = select;
    }
    return { pins, hidden };
  }

  private checkVars(scope: unknown): ScopeVars {
    if (!scope || typeof scope !== "object") throw new AnalyticsError("bad_request", "a scope is an object of variables");
    for (const [key, value] of Object.entries(scope)) {
      if (!/^[A-Za-z_]\w*$/.test(key) || !["string", "number", "boolean"].includes(typeof value)) {
        throw new AnalyticsError("bad_request", `scope variable ${key} must be a string, number or boolean`);
      }
    }
    return scope as ScopeVars;
  }

  private scopeSession(vars: ScopeVars): Promise<ScopeSession> {
    const key = JSON.stringify(Object.entries(vars).sort());
    let pending = this.scopes.get(key);
    if (!pending) {
      if (this.scopes.size >= MAX_SCOPE_SESSIONS) void this.evictScope();
      pending = (async () => {
        const schema = `scope_${++this.counters.scope}`;
        await this.sys.all(`CREATE SCHEMA memory.${schema}`);
        const session = new Session(await this.instance.connect());
        await session.rows(`USE memory.${schema}`);
        return { schema, session, built: "", views: new Set<string>(), hidden: {}, used: 0 };
      })();
      this.scopes.set(key, pending);
    }
    return pending;
  }

  private async evictScope(): Promise<void> {
    const entries = await Promise.all([...this.scopes].map(async ([key, pending]) => ({ key, scope: await pending })));
    const oldest = entries.sort((a, b) => a.scope.used - b.scope.used)[0];
    if (!oldest) return;
    this.scopes.delete(oldest.key);
    await oldest.scope.session.lock(async () => oldest.scope.session.close());
    await this.sys.all(`DROP SCHEMA IF EXISTS memory.${oldest.scope.schema} CASCADE`);
  }

  /**
   * A query through a scope. The scope's connection can see one schema of views, one per shared
   * table, each carrying that table's row policy. Views are rebuilt when a policy or the catalog's
   * schema changes. Scope queries read current data; forks are what pin a snapshot.
   */
  async scopeQuery(args: { scope: ScopeVars; sql: string; params?: Params }): Promise<QueryResult> {
    const vars = this.checkVars(args.scope);
    const scope = await this.scopeSession(vars);
    scope.used = this.now();
    return scope.session.lock(async () => {
      const current = await this.current();
      const stamp = `${this.counters.policy}:${current.schemaVersion}`;
      if (scope.built !== stamp) {
        const { pins, hidden } = await this.viewsFor(vars, current.snapshot, false);
        await this.sys.lock(async () => {
          for (const [table, select] of Object.entries(pins)) await this.sys.rows(`CREATE OR REPLACE VIEW memory.${scope.schema}.${ident(table)} AS ${select}`);
          for (const table of scope.views) if (!(table in pins)) await this.sys.rows(`DROP VIEW IF EXISTS memory.${scope.schema}.${ident(table)}`);
        });
        Object.assign(scope, { built: stamp, views: new Set(Object.keys(pins)), hidden });
      }
      try {
        return await this.runAll(scope.session, args.sql, args.params, "read", current.snapshot);
      } catch (error) {
        throw this.explainHidden(error, scope.hidden);
      }
    });
  }

  private explainHidden(error: unknown, hidden: Record<string, string>): unknown {
    const message = error instanceof AnalyticsError && error.code === "sql_error" ? error.message : "";
    const table = Object.keys(hidden).find((name) => new RegExp(`Table with name ${name}\\b`, "i").test(message));
    return table ? new AnalyticsError("forbidden", `table ${table} is not visible here: ${hidden[table]}`, { rule: "policy", table }) : error;
  }

  // ───────────────────────────── forks ─────────────────────────────

  private get(id: string): ForkRecord {
    const fork = this.forks.get(id);
    if (!fork) throw new AnalyticsError("not_found", `no fork ${id}`);
    return fork;
  }

  /** The fork, if it is open and unexpired. An expired fork is closed and its files removed on the way out. */
  private async live(id: string): Promise<ForkRecord> {
    const fork = this.get(id);
    if (fork.status === "open" && fork.expiresAt <= this.now()) await this.family(fork).run(() => this.closeTree(fork, "expired"));
    if (fork.status !== "open") throw new AnalyticsError("fork_closed", `fork ${fork.name} (${fork.id}) is ${fork.status}`, { status: fork.status });
    return fork;
  }

  /** One gate per top-level fork and its descendants: promotion, re-run, discard and child creation take turns. */
  private family(fork: ForkRecord): Gate {
    let root = fork;
    while (root.parent) root = this.get(root.parent);
    let gate = this.families.get(root.id);
    if (!gate) this.families.set(root.id, (gate = new Gate()));
    return gate;
  }

  private children(fork: ForkRecord): ForkRecord[] {
    return [...this.forks.values()].filter((f) => f.parent === fork.id && f.status === "open");
  }

  private async save(fork: ForkRecord): Promise<void> {
    await this.sys.all("INSERT OR REPLACE INTO ctl.forks VALUES ($1, $2)", [fork.id, JSON.stringify(fork)]);
  }

  private info(fork: ForkRecord): ForkInfo {
    const remaining = this.remaining(fork);
    const tables = new Set([...Object.keys(fork.pins), ...(this.own.get(fork.id)?.values() ?? [])]);
    return {
      id: fork.id,
      name: fork.name,
      parent: fork.parent,
      scope: fork.scope,
      access: fork.access,
      base: fork.base,
      status: fork.status,
      createdAt: iso(fork.createdAt),
      expiresAt: iso(fork.expiresAt),
      tables: [...tables].sort(),
      budget: { seconds: fork.budget, spent: round(fork.spent + fork.childSpent), remaining: Number.isFinite(remaining) ? round(Math.max(0, remaining)) : null },
      ...(fork.requested ? { requested: fork.requested } : {}),
      ...(fork.promoted ? { promoted: fork.promoted } : {}),
      ...(fork.filesRemoved !== undefined ? { filesRemoved: fork.filesRemoved } : {}),
    };
  }

  /** Seconds left before a statement in this fork would be stopped: its own ceiling, or the nearest ancestor's. */
  private remaining(fork: ForkRecord): number {
    for (let f: ForkRecord | undefined = fork; f; f = f.parent ? this.forks.get(f.parent) : undefined) {
      if (f.budget !== null) return f.budget - f.spent - f.childSpent - f.allocated;
    }
    return Infinity;
  }

  /** Adds child spend to ancestors, stopping at the first that has its own budget (it was carved from the next one up). */
  private chargeAncestors(fork: ForkRecord, seconds: number): void {
    for (let f = fork.parent ? this.forks.get(fork.parent) : undefined; f; f = f.parent ? this.forks.get(f.parent) : undefined) {
      f.childSpent += seconds;
      if (f.budget !== null) break;
    }
  }

  private charge(fork: ForkRecord, seconds: number): void {
    fork.spent += seconds;
    if (fork.budget === null) this.chargeAncestors(fork, seconds);
  }

  /**
   * Opens a fork. Nothing is copied and nothing is written to the catalog: the fork is a record
   * with a base snapshot, plus views in DuckDB's in-memory catalog that pin each table to it.
   */
  async fork(args: {
    name: string; snapshot?: number; scope?: ScopeVars | null; access?: Access; admin?: boolean; parent?: string; ttl?: string | number; budget?: { seconds: number };
  }): Promise<ForkInfo> {
    if (!args.name || typeof args.name !== "string") throw new AnalyticsError("bad_request", "a fork needs a name");
    const parent = args.parent ? await this.live(args.parent) : null;
    const create = async (): Promise<ForkInfo> => {
      if (parent && parent.status !== "open") throw new AnalyticsError("fork_closed", `fork ${parent.name} (${parent.id}) is ${parent.status}`);
      const scope = parent ? parent.scope : args.scope ? this.checkVars(args.scope) : null;
      const access = parent ? parent.access : args.admin || !scope ? "admin" : args.access ?? "read";
      const sameScope = (f: ForkRecord) => JSON.stringify(f.scope) === JSON.stringify(scope) && f.access === access;
      const existing = [...this.forks.values()].find(
        (f) => f.status === "open" && f.name === args.name && f.parent === (parent?.id ?? null) && sameScope(f) && f.expiresAt > this.now(),
      );
      if (existing) {
        if (args.snapshot !== undefined && existing.base !== args.snapshot) {
          throw new AnalyticsError("conflict", "The named fork already has a different base snapshot");
        }
        return this.info(existing);
      }
      const current = await this.snapshot();
      const base = args.snapshot ?? current;
      if (!Number.isSafeInteger(base) || base < 0 || base > current || (parent && args.snapshot !== undefined)) {
        throw new AnalyticsError("bad_request", "Choose an existing snapshot for a top-level fork");
      }
      const ttl = parseDuration(args.ttl ?? "1 hour");

      const seconds = args.budget?.seconds ?? null;
      if (seconds !== null && !(seconds > 0)) throw new AnalyticsError("bad_request", "budget.seconds must be positive");
      if (parent) {
        const available = this.remaining(parent);
        if (available <= 0 || (seconds !== null && seconds > available)) {
          throw new AnalyticsError("budget_exceeded", `fork ${parent.name} has ${round(Math.max(0, available))}s of budget left; a child asked for ${seconds ?? "some"}`, {
            remaining: round(Math.max(0, available)),
          });
        }
        if (seconds !== null) parent.allocated += seconds;
      }
      const now = this.now();
      const id = `f${++this.counters.fork}`;
      const expires = now + ttl;
      const fork: ForkRecord = {
        id, name: args.name, parent: parent?.id ?? null, scope, access,
        base, schema: `fork_${id}`, materialized: false, pins: {}, hidden: {},
        status: "open", createdAt: now, expiresAt: parent ? Math.min(expires, parent.expiresAt) : expires,
        budget: seconds, spent: 0, childSpent: 0, allocated: 0,
        generation: 0, seq: 0, statements: 0, read: [], received: false,
      };
      await this.derivePins(fork);
      await this.createPins(fork);
      this.forks.set(id, fork);
      await this.saveKv("counters");
      await this.save(fork);
      if (parent) await this.save(parent);
      return this.info(fork);
    };
    return this.creating.run(() => (parent ? this.family(parent).run(create) : create()));
  }

  /**
   * What the fork sees at its base. From the shared tables: each table pinned to the base snapshot,
   * with the scope's row policies. From a parent fork: the parent's own tables pinned to the base,
   * over the parent's pins.
   */
  private async derivePins(fork: ForkRecord): Promise<void> {
    if (!fork.parent) {
      Object.assign(fork, await this.viewsFor(fork.scope, fork.base, true));
      return;
    }
    const parent = this.get(fork.parent);
    const pins = { ...parent.pins };
    for (const table of await this.tablesAt(parent.schema, fork.base)) {
      pins[table] = `SELECT * FROM lake.${ident(parent.schema)}.${ident(table)} AT (VERSION => ${fork.base})`;
    }
    Object.assign(fork, { pins, hidden: { ...parent.hidden } });
  }

  private async createPins(fork: ForkRecord): Promise<void> {
    await this.sys.lock(async () => {
      await this.sys.rows(`CREATE SCHEMA IF NOT EXISTS memory.pin_${fork.id}`);
      for (const [table, select] of Object.entries(fork.pins)) {
        await this.sys.rows(`CREATE OR REPLACE VIEW memory.pin_${fork.id}.${ident(table)} AS ${select}`);
      }
    });
  }

  /** The fork's connection: private schema first, pinned views second. Its schema is created in the lake on first use. */
  private session(fork: ForkRecord): Promise<Session> {
    let pending = this.sessions.get(fork.id);
    if (!pending) {
      pending = (async () => {
        if (!fork.materialized) {
          await this.sys.all(`CREATE SCHEMA IF NOT EXISTS lake.${fork.schema}`);
          fork.materialized = true;
          await this.save(fork);
        }
        const session = new Session(await this.instance.connect());
        await session.rows(`USE lake.${fork.schema}`);
        await session.rows(`SET search_path = 'lake.${fork.schema},memory.pin_${fork.id}'`);
        return session;
      })();
      this.sessions.set(fork.id, pending);
    }
    return pending;
  }

  /** Tables the fork has written in its private schema, keyed by lower-cased name. */
  private async ownTables(fork: ForkRecord): Promise<Map<string, string>> {
    const rows = fork.materialized
      ? await this.sys.all<{ name: string }>(
          "SELECT table_name AS name FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = $1 AND table_type = 'BASE TABLE' ORDER BY 1",
          [fork.schema],
        )
      : [];
    const own = new Map(rows.map((r) => [r.name.toLowerCase(), r.name]));
    this.own.set(fork.id, own);
    return own;
  }

  async forkQuery(args: { id: string; sql: string; params?: Params }): Promise<QueryResult> {
    const fork = await this.live(args.id);
    const statements = this.split(args.sql, args.params);
    const session = await this.session(fork);
    return session.lock(async () => {
      if (fork.status !== "open") throw new AnalyticsError("fork_closed", `fork ${fork.name} (${fork.id}) is ${fork.status}`);
      let last!: Executed;
      let ms = 0;
      for (const statement of statements) {
        const started = performance.now();
        last = await this.runInFork(fork, session, statement, args.params, false);
        ms += performance.now() - started;
      }
      return { columns: last.columns, rows: last.rows, stats: { ms: round(ms), snapshot: fork.base, changed: last.changed } };
    });
  }

  /** One statement in a fork: guarded, stopped at the budget ceiling, timed, and logged. The caller holds the session. */
  private async runInFork(fork: ForkRecord, session: Session, statement: Statement, params: Params | undefined, replay: boolean): Promise<Executed> {
    guard(statement.tokens, "write");
    const remaining = this.remaining(fork);
    if (remaining <= 0) {
      throw new AnalyticsError("budget_exceeded", `fork ${fork.name} has used its budget of compute-seconds`, { spent: round(fork.spent + fork.childSpent) });
    }
    const own = this.own.get(fork.id) ?? (await this.ownTables(fork));
    const inputs = new Map(Object.keys(fork.pins).filter((t) => !own.has(t.toLowerCase())).map((t) => [t.toLowerCase(), t]));
    const read = tablesReferenced(statement.tokens, inputs);

    let stopped = false;
    const timer = Number.isFinite(remaining)
      ? setTimeout(() => {
          stopped = true;
          session.conn.interrupt();
        }, remaining * 1000)
      : undefined;
    const started = performance.now();
    let result: Executed | undefined;
    let failure: unknown;
    try {
      result = await session.execute(statement.text, params, FORK_KINDS);
    } catch (error) {
      failure = stopped
        ? new AnalyticsError("budget_exceeded", `fork ${fork.name} reached its budget of ${fork.budget ?? "its parent's"} compute-seconds; the statement was stopped`)
        : this.explainHidden(error, fork.hidden);
    } finally {
      clearTimeout(timer);
    }
    const ms = performance.now() - started;
    this.charge(fork, ms / 1000);

    if (result && !READ_KINDS.has(result.kind)) {
      await this.ownTables(fork);
      // DROP VIEW or ALTER VIEW can resolve to a pinned view. Put back whatever is missing.
      if (result.kind === "DROP" || result.kind === "ALTER") await this.createPins(fork);
    }
    if (result) fork.read = [...new Set([...fork.read, ...read])].sort();
    fork.statements++;
    const record: StatementRecord = {
      seq: ++fork.seq, generation: fork.generation, sql: statement.text, ...(params ? { params } : {}),
      kind: result?.kind ?? "ERROR", read, ms: round(ms), rows: result ? (READ_KINDS.has(result.kind) ? result.rows.length : result.changed) : 0,
      at: iso(this.now()), ...(replay ? { replay } : {}), ...(failure ? { error: failure instanceof Error ? failure.message : String(failure) } : {}),
    };
    await this.sys.all("INSERT INTO ctl.statements VALUES ($1, $2, $3)", [fork.id, record.seq, JSON.stringify(record)]);
    await this.save(fork);
    for (const ancestor of this.ancestors(fork)) await this.save(ancestor);
    if (failure) throw failure;
    return result!;
  }

  private ancestors(fork: ForkRecord): ForkRecord[] {
    const out: ForkRecord[] = [];
    for (let f = fork.parent ? this.forks.get(fork.parent) : undefined; f; f = f.parent ? this.forks.get(f.parent) : undefined) out.push(f);
    return out;
  }

  private targetSchema(fork: ForkRecord): string {
    return fork.parent ? this.get(fork.parent).schema : "main";
  }

  private async computeDiff(fork: ForkRecord, samples = 0): Promise<Diff> {
    const own = [...(await this.ownTables(fork)).values()];
    const pinned = new Set([...Object.keys(fork.pins), ...Object.keys(fork.hidden)].map((t) => t.toLowerCase()));
    const moved = await this.changedSince(this.targetSchema(fork), fork.base);
    const diff: Diff = {
      base: fork.base,
      added: own.filter((t) => !pinned.has(t.toLowerCase())),
      changed: own.filter((t) => pinned.has(t.toLowerCase())),
      dropped: [],
      rows: {},
      schema: {},
      read: fork.read,
      stale: fork.read.filter((t) => moved.has(t)),
      conflicts: own.filter((t) => moved.has(t)),
      cost: { seconds: round(fork.spent + fork.childSpent) },
      statements: fork.statements,
    };
    await this.sys.lock(async () => {
      for (const table of own) {
        const from = `lake.${fork.schema}.${ident(table)}`;
        diff.rows[table] = (await this.sys.rows<{ n: number }>(`SELECT count(*) AS n FROM ${from}`))[0]!.n;
        diff.schema[table] = await this.sys.rows<Column>(
          "SELECT column_name AS name, data_type AS type FROM information_schema.columns WHERE table_catalog = 'lake' AND table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
          [fork.schema, table],
        );
        if (samples > 0) (diff.samples ??= {})[table] = await this.sys.rows(`SELECT * FROM ${from} LIMIT ${Math.min(Math.floor(samples), 20)}`);
      }
    });
    return diff;
  }

  /** A summary of what the fork changed, sized for a reviewer: names, row counts, columns. Sample rows on request. */
  async diff(args: { id: string; samples?: number }): Promise<Diff> {
    const fork = this.get(args.id);
    if (fork.status !== "open") {
      if (fork.final) return fork.final;
      throw new AnalyticsError("fork_closed", `fork ${fork.name} (${fork.id}) is ${fork.status}`);
    }
    await this.live(args.id);
    return this.computeDiff(fork, args.samples);
  }

  async log(args: { id: string }): Promise<ForkLog> {
    const fork = this.get(args.id);
    const rows = await this.sys.all<{ doc: string }>("SELECT doc FROM ctl.statements WHERE fork = $1 ORDER BY seq", [fork.id]);
    return {
      fork: this.info(fork),
      statements: rows.map((r) => JSON.parse(r.doc) as StatementRecord),
      read: fork.read,
      cost: { seconds: round(fork.spent + fork.childSpent) },
      snapshots: { base: fork.base, ...(fork.promoted ? { promoted: fork.promoted.snapshot } : {}) },
    };
  }

  async forkInfo(args: { id: string }): Promise<ForkInfo> {
    return this.info(this.get(args.id));
  }

  async listForks(args: { status?: ForkStatus } = {}): Promise<ForkInfo[]> {
    return [...this.forks.values()].filter((f) => !args.status || f.status === args.status).map((f) => this.info(f));
  }

  /** Records that the fork's holder wants these tables published. Someone allowed to promote decides. */
  async requestPromote(args: { id: string; tables?: string[]; checks?: string[] }): Promise<ForkInfo> {
    const fork = await this.live(args.id);
    fork.requested = { ...(args.tables ? { tables: args.tables } : {}), ...(args.checks ? { checks: args.checks } : {}), at: iso(this.now()) };
    await this.save(fork);
    return this.info(fork);
  }

  /**
   * Publishes chosen tables to the parent in one catalog snapshot, then closes the fork.
   *
   * Rejected when a promoted table changed on the parent after the base (`conflict`), whatever
   * `onStale` says. When a table the fork read changed: "reject" refuses, "allow" publishes anyway,
   * and "rerun" re-executes the fork's recorded statements on a new base and publishes that.
   */
  async promote(args: { id: string; tables?: string[]; checks?: string[]; onStale?: OnStale; admin?: boolean; job?: JobCommit }): Promise<PromoteResult> {
    const fork = await this.live(args.id);
    if (!args.admin && fork.access === "read") {
      throw new AnalyticsError("forbidden", `fork ${fork.name} was opened by a scope with access "read", which may not promote; open the scope with access "write" or have an approver promote it`, { rule: "promote" });
    }
    const onStale = args.onStale ?? "reject";
    return this.family(fork).run(async () => {
      if (fork.status !== "open") throw new AnalyticsError("fork_closed", `fork ${fork.name} (${fork.id}) is ${fork.status}`);
      const parent = fork.parent ? this.get(fork.parent) : null;
      if (args.job && parent) throw new AnalyticsError("bad_request", "job state commits with a promotion into the shared tables, not into a parent fork");
      const session = await this.session(fork);
      const target = parent ? await this.session(parent) : null;
      const work = () => this.promoteHeld(fork, parent, session, { ...args, onStale });
      const result = await session.lock(() => (target ? target.lock(work) : work()));
      await this.closeTree(fork, "promoted");
      return result;
    });
  }

  private async promoteHeld(
    fork: ForkRecord, parent: ForkRecord | null, session: Session,
    args: { tables?: string[]; checks?: string[]; onStale: OnStale; job?: JobCommit },
  ): Promise<PromoteResult> {
    const targetSchema = parent ? parent.schema : "main";
    const checks = args.checks ?? [];
    for (const name of checks) if (!this.checks[name]) throw new AnalyticsError("not_found", `no check named ${name}`);
    let rerun = false;

    const assess = async () => {
      const own = await this.ownTables(fork);
      const tables = (args.tables ?? [...own.values()]).map((t) => {
        const actual = own.get(t.toLowerCase());
        if (!actual) throw new AnalyticsError("not_found", `fork ${fork.name} has no table ${t}`);
        return actual;
      });
      const moved = await this.changedSince(targetSchema, fork.base);
      const conflicts = tables.filter((t) => moved.has(t));
      if (conflicts.length > 0) {
        throw new AnalyticsError("conflict", `${conflicts.join(", ")} changed on the parent after snapshot ${fork.base}, where this fork started`, {
          tables: conflicts, base: fork.base, changedAt: Object.fromEntries(conflicts.map((t) => [t, moved.get(t)])),
        });
      }
      return { tables, stale: fork.read.filter((t) => moved.has(t)) };
    };
    const staleError = (stale: string[]) =>
      new AnalyticsError("stale", `the fork read ${stale.join(", ")}, which changed on the parent after snapshot ${fork.base}`, { tables: stale, base: fork.base });

    for (let attempt = 0; attempt < 3; attempt++) {
      const { stale } = await assess();
      if (stale.length > 0 && args.onStale === "reject") throw staleError(stale);
      if (stale.length > 0 && args.onStale === "rerun") {
        await this.rebase(fork, session);
        session = await this.session(fork);
        rerun = true;
        continue;
      }

      const failures: CheckFailure[] = [];
      for (const name of checks) {
        const started = performance.now();
        try {
          const rows = await session.rows(`SELECT * FROM (${this.checks[name]}) AS failing LIMIT 5`);
          if (rows.length > 0) failures.push({ check: name, rows });
        } catch (error) {
          failures.push({ check: name, error: sqlError(error).message });
        }
        this.charge(fork, (performance.now() - started) / 1000);
      }
      if (failures.length > 0) {
        throw new AnalyticsError("checks_failed", `check ${failures.map((f) => f.check).join(", ")} failed; nothing was promoted`, { failures });
      }

      // Hold the shared-table lock to look once more and commit, so nothing lands in between.
      const done = await this.admin.lock(async () => {
        const again = await assess();
        if (again.stale.length > stale.length && args.onStale !== "allow") return null;
        const snapshot = await this.commit(fork, targetSchema, again.tables, args.job);
        return { snapshot, tables: again.tables, stale: again.stale };
      });
      if (!done) continue;

      if (parent) {
        // The parent now depends on whatever the child read from tables they both see pinned.
        parent.read = [...new Set([...parent.read, ...fork.read.filter((t) => t in parent.pins)])].sort();
        parent.received = true;
        await this.ownTables(parent);
        await this.save(parent);
      }
      fork.promoted = { snapshot: done.snapshot, tables: done.tables, target: parent ? parent.id : "main" };
      fork.final = await this.computeDiff(fork);
      return {
        fork: fork.id, target: fork.promoted.target, snapshot: done.snapshot, base: fork.base, tables: done.tables, checks,
        rerun, stale: done.stale, cost: { seconds: round(fork.spent + fork.childSpent) },
      };
    }
    throw staleError((await assess()).stale);
  }

  /** The promotion itself: one DuckLake transaction, so one catalog snapshot, for every table and the job state. */
  private async commit(fork: ForkRecord, targetSchema: string, tables: string[], job: JobCommit | undefined): Promise<number> {
    const state = Object.entries(job?.state ?? {});
    if (tables.length === 0 && state.length === 0) return this.snapshot();
    const tag = JSON.stringify({ promotion: crypto.randomUUID(), fork: fork.id, name: fork.name, tables });
    await this.admin.rows("BEGIN");
    try {
      await this.admin.rows(`CALL lake.set_commit_message('cf-analytics', ${quote(`promote ${fork.name} (${fork.id})`)}, extra_info => ${quote(tag)})`);
      for (const table of tables) {
        await this.admin.rows(`CREATE OR REPLACE TABLE lake.${ident(targetSchema)}.${ident(table)} AS FROM lake.${fork.schema}.${ident(table)}`);
      }
      for (const [key, value] of state) {
        await this.admin.rows("DELETE FROM lake.cf_meta.job_state WHERE job = $1 AND key = $2", [job!.name, key]);
        await this.admin.rows("INSERT INTO lake.cf_meta.job_state VALUES ($1, $2, $3)", [job!.name, key, JSON.stringify(value)]);
      }
      await this.admin.rows("COMMIT");
    } catch (error) {
      await this.admin.rows("ROLLBACK").catch(() => undefined);
      throw error;
    }
    const [row] = await this.sys.all<{ id: number }>(`SELECT snapshot_id AS id FROM ${MD}.ducklake_snapshot_changes WHERE commit_extra_info = $1`, [tag]);
    return row!.id;
  }

  /**
   * Re-run: throw away what the fork wrote, move its base to the current snapshot, and execute its
   * recorded writing statements again in order. The result is a function of the statements and the
   * new inputs; nothing is merged.
   */
  private async rebase(fork: ForkRecord, session: Session): Promise<void> {
    if (this.children(fork).length > 0) throw new AnalyticsError("bad_request", `fork ${fork.name} has open child forks; close them before a re-run`);
    if (fork.received) {
      throw new AnalyticsError("bad_request", `fork ${fork.name} holds tables promoted from a child fork, which its own statement log cannot reproduce; re-run is not available`);
    }
    const previous = (await this.log({ id: fork.id })).statements.filter((s) => s.generation === fork.generation && !s.error && !READ_KINDS.has(s.kind));
    session.close();
    this.sessions.delete(fork.id);
    await this.dropForkSchema(fork);
    await this.sys.all(`DROP SCHEMA IF EXISTS memory.pin_${fork.id} CASCADE`);
    Object.assign(fork, { base: await this.snapshot(), generation: fork.generation + 1, statements: 0, read: [], materialized: false });
    await this.derivePins(fork);
    await this.createPins(fork);
    this.own.delete(fork.id);
    const fresh = await this.session(fork);
    await fresh.lock(async () => {
      for (const statement of previous) {
        await this.runInFork(fork, fresh, splitStatements(statement.sql)[0]!, statement.params as Params | undefined, true);
      }
    });
  }

  /** Drops the fork's schema from the catalog and deletes the files only it wrote. Returns how many files were removed. */
  private async dropForkSchema(fork: ForkRecord): Promise<number> {
    if (!fork.materialized) return 0;
    const [row] = await this.sys.all<{ path: string; relative: boolean }>(
      `SELECT path, path_is_relative AS relative FROM ${MD}.ducklake_schema WHERE schema_name = $1 ORDER BY begin_snapshot DESC LIMIT 1`,
      [fork.schema],
    );
    await this.sys.all(`DROP SCHEMA IF EXISTS lake.${fork.schema} CASCADE`);
    // DuckLake keeps a dropped table's files until its snapshots are expired, and expiring snapshots
    // would break other forks' pins. A fork's files were never visible to anyone else, so they are
    // removed directly.
    const root = join(this.dataDir, "data");
    const dir = row ? resolve(row.relative ? join(root, row.path) : row.path) : join(root, fork.schema);
    if (!dir.startsWith(root + sep) || !existsSync(dir)) return 0;
    const files = walk(dir);
    rmSync(dir, { recursive: true, force: true });
    return files.length;
  }

  /** Closes a fork and its descendants. The caller holds the family gate. */
  private async closeTree(fork: ForkRecord, status: Exclude<ForkStatus, "open">): Promise<void> {
    if (fork.status !== "open") return;
    for (const child of this.children(fork)) await this.closeTree(child, status === "promoted" ? "discarded" : status);
    fork.final ??= await this.computeDiff(fork).catch(() => undefined);
    fork.status = status;
    const pending = this.sessions.get(fork.id);
    if (pending) {
      const session = await pending;
      session.conn.interrupt();
      await session.lock(async () => session.close());
      this.sessions.delete(fork.id);
    }
    this.own.delete(fork.id);
    await this.sys.all(`DROP SCHEMA IF EXISTS memory.pin_${fork.id} CASCADE`);
    fork.filesRemoved = await this.dropForkSchema(fork);

    const parent = fork.parent ? this.forks.get(fork.parent) : undefined;
    if (parent && fork.budget !== null) {
      // Return the unspent part of the child's allocation; what it used stays deducted.
      parent.allocated -= fork.budget;
      parent.childSpent += fork.spent + fork.childSpent;
      if (parent.budget === null) this.chargeAncestors(parent, fork.spent + fork.childSpent);
    }
    if (parent) await this.save(parent);
    await this.save(fork);
    if (!fork.parent) this.families.delete(fork.id);
  }

  async discard(args: { id: string }): Promise<ForkInfo> {
    const fork = this.get(args.id);
    await this.family(fork).run(() => this.closeTree(fork, "discarded"));
    return this.info(fork);
  }

  /** Closes every fork whose time-to-live has passed and removes its files. The server calls this on a timer. */
  async sweep(): Promise<ForkInfo[]> {
    const expired: ForkInfo[] = [];
    for (const fork of [...this.forks.values()]) {
      if (fork.status !== "open" || fork.expiresAt > this.now()) continue;
      await this.family(fork).run(() => this.closeTree(fork, "expired"));
      expired.push(this.info(fork));
    }
    return expired;
  }

  // ───────────────────────────── jobs ─────────────────────────────

  private async jobState(job: string): Promise<Record<string, unknown>> {
    const rows = await this.sys.all<{ key: string; value: string }>("SELECT key, value FROM lake.cf_meta.job_state WHERE job = $1", [job]);
    return Object.fromEntries(rows.map((r) => [r.key, JSON.parse(r.value)]));
  }

  private async saveRun(run: RunRecord): Promise<void> {
    await this.sys.all("INSERT OR REPLACE INTO ctl.runs VALUES ($1, $2, $3, $4, $5)", [run.id, run.job, Number(run.id.slice(1)), run.slot ?? null, JSON.stringify(run)]);
  }

  /** Starts a run record and returns the job's committed state. A second run for the same scheduled slot is refused. */
  async jobBegin(args: { job: string; kind?: RunKind; range?: { from: string; to: string }; slot?: string }): Promise<{ run: RunRecord | null; state: Record<string, unknown> }> {
    return this.startingJob.run(async () => {
      if (args.slot) {
        const taken = await this.sys.all("SELECT id FROM ctl.runs WHERE job = $1 AND slot = $2", [args.job, args.slot]);
        if (taken.length > 0) return { run: null, state: {} };
      }
      const run: RunRecord = {
        id: `r${++this.counters.run}`, job: args.job, kind: args.kind ?? "manual", status: "running",
        ...(args.range ? { range: args.range } : {}), ...(args.slot ? { slot: args.slot } : {}),
        startedAt: iso(this.now()), rows: 0, published: [], cost: { seconds: 0 },
      };
      await this.saveKv("counters");
      await this.saveRun(run);
      return { run, state: await this.jobState(args.job) };
    });
  }

  async jobFinish(args: { id: string } & Partial<RunRecord>): Promise<RunRecord> {
    const [row] = await this.sys.all<{ doc: string }>("SELECT doc FROM ctl.runs WHERE id = $1", [args.id]);
    if (!row) throw new AnalyticsError("not_found", `no run ${args.id}`);
    const before = JSON.parse(row.doc) as RunRecord;
    const now = this.now();
    const run: RunRecord = { ...before, ...args, id: before.id, job: before.job, startedAt: before.startedAt, finishedAt: iso(now), ms: now - Date.parse(before.startedAt) };
    await this.saveRun(run);
    return run;
  }

  async jobRuns(args: { job?: string; limit?: number } = {}): Promise<RunRecord[]> {
    const rows = await this.sys.all<{ doc: string }>(
      `SELECT doc FROM ctl.runs WHERE ($1 IS NULL OR job = $1) ORDER BY seq DESC LIMIT ${Math.min(Math.floor(args.limit ?? 50), 500)}`,
      [args.job ?? null],
    );
    return rows.map((r) => JSON.parse(r.doc) as RunRecord);
  }

  /** For each published table: when its job last succeeded, and whether that is older than the job's stated interval. */
  async jobFreshness(args: { jobs: Array<{ name: string; publishes: string[]; freshness?: string | number }> }): Promise<Freshness[]> {
    const now = this.now();
    const out: Freshness[] = [];
    for (const job of args.jobs) {
      if (job.freshness === undefined) continue;
      const last = (await this.jobRuns({ job: job.name, limit: 500 })).find((r) => r.status === "succeeded");
      const at = last?.finishedAt ?? null;
      for (const table of job.publishes) {
        out.push({
          table, job: job.name, lastPublished: at, snapshot: last?.snapshot ?? null, expected: String(job.freshness),
          late: at === null || now - Date.parse(at) > parseDuration(job.freshness),
        });
      }
    }
    return out;
  }

  // ───────────────────────────── dispatch ─────────────────────────────

  /** One entry point for the HTTP server: an operation name and its JSON arguments. */
  async call(op: string, args: any = {}): Promise<unknown> {
    switch (op) {
      case "query": return this.query(args.sql, args.params);
      case "snapshot": return { snapshot: await this.snapshot() };
      case "snapshots": return this.snapshots(args);
      case "policy.set": return this.setPolicy(args.table, args.predicate ?? null).then(() => ({ ok: true }));
      case "check.define": return this.defineCheck(args.name, args.sql).then(() => ({ ok: true }));
      case "scope.query": return this.scopeQuery(args);
      case "fork.open": return this.fork(args);
      case "fork.query": return this.forkQuery(args);
      case "fork.diff": return this.diff(args);
      case "fork.promote": return this.promote(args);
      case "fork.request": return this.requestPromote(args);
      case "fork.discard": return this.discard(args);
      case "fork.log": return this.log(args);
      case "fork.info": return this.forkInfo(args);
      case "fork.list": return this.listForks(args);
      case "sweep": return this.sweep();
      case "job.begin": return this.jobBegin(args);
      case "job.finish": return this.jobFinish(args);
      case "job.runs": return this.jobRuns(args);
      case "job.freshness": return this.jobFreshness(args);
      default: throw new AnalyticsError("not_found", `no operation ${op}`);
    }
  }
}
