import { AnalyticsError } from "./errors.ts";
import type { Duration, Row } from "./types.ts";

const UNITS: Record<string, number> = {
  ms: 1, millisecond: 1,
  s: 1000, sec: 1000, second: 1000,
  m: 60_000, min: 60_000, minute: 60_000,
  h: 3_600_000, hr: 3_600_000, hour: 3_600_000,
  d: 86_400_000, day: 86_400_000,
  w: 604_800_000, week: 604_800_000,
};

/** "2 hours" -> 7200000. A number is taken as milliseconds. */
export function parseDuration(value: Duration): number {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  const match = /^\s*(\d+(?:\.\d+)?)\s*([a-z]+)\s*$/i.exec(String(value));
  const name = match?.[2]!.toLowerCase() ?? "";
  const unit = UNITS[name] ?? UNITS[name.replace(/s$/, "")];
  if (!match || !unit) throw new AnalyticsError("bad_request", `not a duration: ${JSON.stringify(value)}`);
  return Number(match[1]) * unit;
}

function fieldMatches(field: string, value: number, min: number): boolean {
  return field.split(",").some((part) => {
    const [range, stepText] = part.split("/");
    const step = stepText ? Number(stepText) : 1;
    let from = min;
    let to = Infinity;
    if (range !== "*") {
      const [a, b] = range!.split("-").map(Number);
      from = a!;
      to = b ?? (stepText ? Infinity : a!);
    }
    return value >= from && value <= to && (value - from) % step === 0;
  });
}

/**
 * Whether a five-field cron expression (minute hour day-of-month month day-of-week, UTC) matches
 * the minute `at` falls in. Supports `*`, lists, ranges and steps; no names.
 */
export function cronMatches(expression: string, at: Date): boolean {
  const fields = expression.trim().split(/\s+/);
  if (fields.length !== 5) throw new AnalyticsError("bad_request", `not a five-field cron expression: ${expression}`);
  const values = [at.getUTCMinutes(), at.getUTCHours(), at.getUTCDate(), at.getUTCMonth() + 1, at.getUTCDay()];
  const mins = [0, 0, 1, 1, 0];
  return fields.every((field, i) => fieldMatches(field, values[i]!, mins[i]!));
}

/** `"` -quoted SQL identifier. */
export function ident(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * One multi-row INSERT with positional parameters. Column names come from the first row.
 * Kept as plain SQL so a fork's statement log can replay it.
 */
export function insertStatement(table: string, rows: ReadonlyArray<Row>): { sql: string; params: unknown[] } {
  const columns = Object.keys(rows[0] ?? {});
  if (columns.length === 0) throw new AnalyticsError("bad_request", "insert needs at least one row with at least one column");
  const params: unknown[] = [];
  const tuples = rows.map((row) => `(${columns.map((c) => `$${params.push(row[c] ?? null)}`).join(", ")})`);
  return { sql: `INSERT INTO ${ident(table)} (${columns.map(ident).join(", ")}) VALUES ${tuples.join(", ")}`, params };
}
