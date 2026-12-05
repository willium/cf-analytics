/** A native DuckDB process over a local DuckLake catalog. */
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

interface ScopeSession {
  schema: string;
  session: Session;
  /** Policy version and catalog schema version the views were built for. */
  built: string;
  views: Set<string>;
  hidden: Record<string, string>;
  used: number;
}

const round = (seconds: number) => Math.round(seconds * 1000) / 1000;
const iso = (ms: number) => new Date(ms).toISOString();
const literal = (value: string | number | boolean) =>
  typeof value === "string" ? quote(value) : typeof value === "boolean" ? (value ? "TRUE" : "FALSE") : String(Number(value));

export class Engine {
  readonly dataDir: string;
  private now: () => number;
  private extensionPath: string | undefined;
  private instance!: DuckDBInstance;
  /** Internal work against the catalog and metadata. */
  private sys!: Session;
  /** Serialize work against the shared tables. */
  private admin!: Session;
  private scopes = new Map<string, Promise<ScopeSession>>();
  private policies: Record<string, string> = {};
  private counters = { policy: 0, scope: 0 };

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
    ]) await this.sys.rows(ddl);
    this.admin = new Session(await this.instance.connect());
    await this.admin.rows("USE lake.main");

    for (const { key, value } of await this.sys.rows<{ key: string; value: string }>("SELECT key, value FROM ctl.kv")) {
      if (key === "policies") this.policies = JSON.parse(value);
      else if (key === "counters") this.counters = { ...this.counters, ...JSON.parse(value), scope: 0 };
    }
  }

  async close(): Promise<void> {
    for (const scope of await Promise.all(this.scopes.values())) scope.session.close();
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

  /** Current catalog snapshot id. */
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

  private async saveKv(key: "policies" | "counters"): Promise<void> {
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

  // ───────────────────────────── scopes ─────────────────────────────

  /**
   * The SELECT behind each view a scope sees: every table in `main` at `snapshot`, with its row
   * policy applied.
   */
  private async viewsFor(scope: ScopeVars, snapshot: number): Promise<{ pins: Record<string, string>; hidden: Record<string, string> }> {
    const pins: Record<string, string> = {};
    const hidden: Record<string, string> = {};
    for (const table of await this.tablesAt("main", snapshot)) {
      let select = `SELECT * FROM lake.main.${ident(table)}`;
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
   * schema changes.
   */
  async scopeQuery(args: { scope: ScopeVars; sql: string; params?: Params }): Promise<QueryResult> {
    const vars = this.checkVars(args.scope);
    const scope = await this.scopeSession(vars);
    scope.used = this.now();
    return scope.session.lock(async () => {
      const current = await this.current();
      const stamp = `${this.counters.policy}:${current.schemaVersion}`;
      if (scope.built !== stamp) {
        const { pins, hidden } = await this.viewsFor(vars, current.snapshot);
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

  // ───────────────────────────── dispatch ─────────────────────────────

  /** One entry point for the HTTP server: an operation name and its JSON arguments. */
  async call(op: string, args: any = {}): Promise<unknown> {
    switch (op) {
      case "query": return this.query(args.sql, args.params);
      case "snapshot": return { snapshot: await this.snapshot() };
      case "policy.set": return this.setPolicy(args.table, args.predicate ?? null).then(() => ({ ok: true }));
      case "scope.query": return this.scopeQuery(args);
      default: throw new AnalyticsError("not_found", `no operation ${op}`);
    }
  }
}
