/** Thin helpers over `@duckdb/node-api`: a serialized connection, JSON-safe results, and loading DuckLake. */
import { DuckDBInstance, StatementType, type DuckDBConnection, type DuckDBResultReader } from "@duckdb/node-api";
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { AnalyticsError } from "../errors.ts";
import type { Column, Params, Row } from "../types.ts";

/** Runs one async function at a time, in arrival order. */
export class Gate {
  private tail: Promise<unknown> = Promise.resolve();

  run<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.tail.then(fn);
    this.tail = next.catch(() => undefined);
    return next;
  }
}

export interface Executed {
  columns: Column[];
  rows: Row[];
  /** DuckDB's statement type: SELECT, CREATE, INSERT, ... */
  kind: string;
  changed: number;
}

const WIDE_INTEGER = /^U?(BIG|HUGE)INT$/;

function toResult(reader: DuckDBResultReader): { columns: Column[]; rows: Row[] } {
  const names = reader.columnNames();
  const columns = reader.columnTypes().map((type, i) => ({ name: names[i]!, type: String(type) }));
  const rows = reader.getRowObjectsJson() as Row[];
  // The JSON form keeps 64-bit integers and decimals as strings. Numbers are friendlier when they fit.
  const numeric = columns.filter((c) => WIDE_INTEGER.test(c.type) || c.type.startsWith("DECIMAL"));
  for (const row of rows) {
    for (const { name, type } of numeric) {
      const value = row[name];
      if (typeof value !== "string") continue;
      const n = Number(value);
      if (type.startsWith("DECIMAL") || Number.isSafeInteger(n)) row[name] = n;
    }
  }
  return { columns, rows };
}

export function sqlError(error: unknown): AnalyticsError {
  if (error instanceof AnalyticsError) return error;
  return new AnalyticsError("sql_error", error instanceof Error ? error.message : String(error));
}

/** One DuckDB connection. A connection runs one statement at a time, so callers queue through `lock`. */
export class Session {
  conn: DuckDBConnection;
  private gate = new Gate();

  constructor(conn: DuckDBConnection) {
    this.conn = conn;
  }

  /** Holds the connection for the duration of `fn`. Inside it, use `execute` and `rows`, not `all`. */
  lock<T>(fn: () => Promise<T>): Promise<T> {
    return this.gate.run(fn);
  }

  /** Prepares and runs one statement. `allowed` limits the statement types that may run. */
  async execute(sql: string, params?: Params, allowed?: ReadonlySet<string>, denied?: ReadonlySet<string>): Promise<Executed> {
    try {
      const prepared = await this.conn.prepare(sql);
      try {
        const kind = StatementType[prepared.statementType] ?? "UNKNOWN";
        if ((allowed && !allowed.has(kind)) || denied?.has(kind)) {
          throw new AnalyticsError("forbidden", `${kind} statements are not allowed here`, { rule: "statement" });
        }
        if (params) prepared.bind(params as never);
        const reader = await prepared.runAndReadAll();
        return { ...toResult(reader), kind, changed: Number(reader.rowsChanged) };
      } finally {
        prepared.destroySync();
      }
    } catch (error) {
      throw sqlError(error);
    }
  }

  async rows<T = Row>(sql: string, params?: Params): Promise<T[]> {
    return (await this.execute(sql, params)).rows as T[];
  }

  /** `rows`, taking the lock itself. */
  all<T = Row>(sql: string, params?: Params): Promise<T[]> {
    return this.lock(() => this.rows<T>(sql, params));
  }

  close(): void {
    this.conn.closeSync();
  }
}

export const quote = (text: string) => `'${text.replaceAll("'", "''")}'`;

/** `.duckdb-extensions/<version>/<platform>/ducklake.duckdb_extension` in the working directory or a parent. */
function cachedExtension(version: string, platform: string): string | undefined {
  for (let dir = process.cwd(); ; dir = dirname(dir)) {
    const candidate = join(dir, ".duckdb-extensions", version, platform, "ducklake.duckdb_extension");
    if (existsSync(candidate)) return candidate;
    if (dirname(dir) === dir) return undefined;
  }
}

/**
 * Loads DuckLake. In order: an explicit path, DUCKLAKE_EXTENSION_PATH, a file fetched by
 * `scripts/fetch-extension.sh`, then DuckDB's own `INSTALL ducklake` (which needs network access).
 */
export async function loadDuckLake(session: Session, explicit?: string): Promise<void> {
  const [info] = await session.rows<{ version: string; platform: string }>(
    "SELECT version() AS version, (SELECT platform FROM pragma_platform()) AS platform",
  );
  const path = explicit ?? process.env.DUCKLAKE_EXTENSION_PATH ?? cachedExtension(info!.version, info!.platform);
  try {
    if (path) await session.rows(`LOAD ${quote(path)}`);
    else {
      await session.rows("INSTALL ducklake");
      await session.rows("LOAD ducklake");
    }
  } catch (error) {
    throw new AnalyticsError(
      "sql_error",
      `could not load the DuckLake extension for DuckDB ${info!.version} (${info!.platform}): ${sqlError(error).message}. ` +
        "Run `pnpm --filter cf-analytics fetch-extension`, or set DUCKLAKE_EXTENSION_PATH to the extension file.",
    );
  }
}

export async function openInstance(): Promise<DuckDBInstance> {
  return DuckDBInstance.create(":memory:");
}
