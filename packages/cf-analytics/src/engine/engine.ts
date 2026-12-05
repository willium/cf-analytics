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
/** The unscoped handle may run anything except statements that would change the shared connection itself. */
const ADMIN_DENIED = new Set(["TRANSACTION", "ATTACH", "DETACH", "SET", "VARIABLE_SET", "LOAD", "COPY_DATABASE"]);

export interface EngineOptions {
  dataDir: string;
  /** Path to `ducklake.duckdb_extension`. See `loadDuckLake` for the fallbacks. */
  extensionPath?: string;
}

const round = (seconds: number) => Math.round(seconds * 1000) / 1000;
const iso = (ms: number) => new Date(ms).toISOString();
export class Engine {
  readonly dataDir: string;
  private extensionPath: string | undefined;
  private instance!: DuckDBInstance;
  /** Internal work against the catalog and metadata. */
  private sys!: Session;
  /** Serialize work against the shared tables. */
  private admin!: Session;

  private constructor(options: EngineOptions) {
    this.dataDir = resolve(options.dataDir);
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
    this.admin = new Session(await this.instance.connect());
    await this.admin.rows("USE lake.main");
  }

  async close(): Promise<void> {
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

  // ───────────────────────────── admin ─────────────────────────────

  /** Unscoped SQL against the shared tables. One call is one or more autocommitted statements. */
  async query(sql: string, params?: Params): Promise<QueryResult> {
    return this.admin.lock(async () => this.runAll(this.admin, sql, params, (await this.current()).snapshot));
  }

  private async runAll(session: Session, sql: string, params: Params | undefined, snapshot: number): Promise<QueryResult> {
    const statements = this.split(sql, params);
    const started = performance.now();
    let last!: Executed;
    for (const statement of statements) {
      last = await session.execute(statement.text, params, undefined, ADMIN_DENIED);
    }
    return { columns: last.columns, rows: last.rows, stats: { ms: round(performance.now() - started), snapshot, changed: last.changed } };
  }

  private split(sql: string, params: Params | undefined): Statement[] {
    const statements = splitStatements(sql);
    if (statements.length === 0) throw new AnalyticsError("bad_request", "empty statement");
    if (params && statements.length > 1) throw new AnalyticsError("bad_request", "parameters need a single statement");
    return statements;
  }
  // ───────────────────────────── dispatch ─────────────────────────────

  /** One entry point for the HTTP server: an operation name and its JSON arguments. */
  async call(op: string, args: any = {}): Promise<unknown> {
    switch (op) {
      case "query": return this.query(args.sql, args.params);
      case "snapshot": return { snapshot: await this.snapshot() };
      default: throw new AnalyticsError("not_found", `no operation ${op}`);
    }
  }
}
