/**
 * A small SQL tokenizer and the statement guard built on it.
 *
 * The guard is what keeps a scope or a fork from naming tables outside its own view. It is a
 * prototype guard, not engine-level security: it reads tokens, not a bound plan. A managed service
 * would enforce the same rules inside the engine.
 */
import { AnalyticsError } from "../errors.ts";

export interface Token {
  kind: "word" | "quoted" | "string" | "number" | "param" | "punct";
  text: string;
  /** Lower-cased for words, unquoted for quoted identifiers, the raw text otherwise. */
  value: string;
  start: number;
  end: number;
}

export interface Statement {
  /** The statement as written, without its terminating semicolon. */
  text: string;
  tokens: Token[];
}

const isWordStart = (c: string) => /[A-Za-z_]/.test(c) || c.charCodeAt(0) > 127;
const isWord = (c: string) => /[A-Za-z0-9_]/.test(c) || c.charCodeAt(0) > 127;

export function tokenize(sql: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  const push = (kind: Token["kind"], end: number, value?: string) => {
    const text = sql.slice(i, end);
    tokens.push({ kind, text, value: value ?? text, start: i, end });
    i = end;
  };
  const quotedEnd = (from: number, quote: string): number => {
    let j = from + 1;
    while (j < sql.length) {
      if (sql[j] === quote) {
        if (sql[j + 1] === quote) j += 2;
        else return j + 1;
      } else j++;
    }
    throw new AnalyticsError("sql_error", "unterminated quote in statement");
  };
  while (i < sql.length) {
    const c = sql[i]!;
    if (/\s/.test(c)) i++;
    else if (c === "-" && sql[i + 1] === "-") {
      const end = sql.indexOf("\n", i);
      i = end < 0 ? sql.length : end;
    } else if (c === "/" && sql[i + 1] === "*") {
      const end = sql.indexOf("*/", i + 2);
      if (end < 0) throw new AnalyticsError("sql_error", "unterminated comment in statement");
      i = end + 2;
    } else if (c === "'") {
      push("string", quotedEnd(i, "'"));
    } else if (c === '"') {
      const end = quotedEnd(i, '"');
      push("quoted", end, sql.slice(i + 1, end - 1).replaceAll('""', '"'));
    } else if (c === "$") {
      const tag = /^\$(?:[A-Za-z_]\w*)?\$/.exec(sql.slice(i));
      if (tag) {
        // Dollar-quoted string: $$ ... $$ or $tag$ ... $tag$.
        const close = sql.indexOf(tag[0], i + tag[0].length);
        if (close < 0) throw new AnalyticsError("sql_error", "unterminated dollar-quoted string in statement");
        push("string", close + tag[0].length);
      } else {
        let j = i + 1;
        while (j < sql.length && isWord(sql[j]!)) j++;
        push("param", j);
      }
    } else if (/[0-9]/.test(c)) {
      const match = /^\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(sql.slice(i))!;
      push("number", i + match[0].length);
    } else if (isWordStart(c)) {
      let j = i + 1;
      while (j < sql.length && isWord(sql[j]!)) j++;
      push("word", j, sql.slice(i, j).toLowerCase());
    } else {
      push("punct", i + 1);
    }
  }
  return tokens;
}

/** Splits on top-level semicolons. */
export function splitStatements(sql: string): Statement[] {
  const groups: Token[][] = [[]];
  for (const token of tokenize(sql)) {
    if (token.kind === "punct" && token.value === ";") groups.push([]);
    else groups.at(-1)!.push(token);
  }
  return groups.filter((tokens) => tokens.length > 0).map((tokens) => ({ text: sql.slice(tokens[0]!.start, tokens.at(-1)!.end), tokens }));
}

/** Catalogs and schemas a scope or fork may not name. Unqualified names resolve through its own search path. */
const RESERVED = new Set(["lake", "memory", "system", "temp", "main", "ctl", "cf_meta", "information_schema", "pg_catalog"]);
const RESERVED_PREFIX = /^(fork_|pin_|scope_|__ducklake)/;

/** Functions that read files, other catalogs, or run SQL passed as a string. */
const DENIED_FUNCTION = /^(read_.*|.*_scan|parquet_.*|glob|duckdb_.*|pragma_.*|ducklake_.*|query|query_table|sniff_csv|getenv|sql_auto_complete|json_execute_serialized_sql)$/;

const READ_STARTS = new Set(["select", "with", "from", "values", "describe", "summarize", "explain"]);
const WRITE_STARTS = new Set(["create", "insert", "update", "delete", "drop", "alter", "merge"]);
const OBJECT_KINDS = new Set(["table", "view", "schema", "database", "macro", "function", "sequence", "type", "secret", "index"]);

const deny = (message: string, rule: string) => new AnalyticsError("forbidden", message, { rule });

/**
 * Rejects a statement that could reach outside the caller's view. `mode` "read" allows queries
 * only; "write" also allows DML and table or view DDL (a fork writing in its private schema).
 */
export function guard(tokens: Token[], mode: "read" | "write"): void {
  const first = tokens[0];
  if (!first) throw new AnalyticsError("bad_request", "empty statement");
  const start = first.kind === "word" ? first.value : first.value === "(" ? "select" : "";
  if (!READ_STARTS.has(start) && !(mode === "write" && WRITE_STARTS.has(start))) {
    throw deny(
      mode === "read"
        ? `a read scope runs queries only; ${first.text.toUpperCase()} is not allowed`
        : `${first.text.toUpperCase()} is not allowed in a fork`,
      "statement",
    );
  }
  if (start === "create" || start === "drop" || start === "alter") {
    const kind = tokens.find((t) => t.kind === "word" && OBJECT_KINDS.has(t.value));
    if (!kind || (kind.value !== "table" && kind.value !== "view")) {
      throw deny(`a fork may ${start} tables and views only`, "statement");
    }
  }
  for (const [i, token] of tokens.entries()) {
    const next = tokens[i + 1];
    const prev = tokens[i - 1];
    const isName = token.kind === "word" || token.kind === "quoted";
    if (isName && next?.value === "." && next.kind === "punct") {
      const name = token.value.toLowerCase();
      if (RESERVED.has(name) || RESERVED_PREFIX.test(name)) {
        throw deny(`qualified name "${token.value}.…" is not allowed: use unqualified table names, which resolve inside this scope or fork`, "qualified_name");
      }
    }
    if (token.kind === "word" && next?.value === "(" && prev?.value !== "." && DENIED_FUNCTION.test(token.value)) {
      throw deny(`function ${token.value}() is not available in a scope or fork`, "function");
    }
    if (token.kind === "string" && prev?.kind === "word" && (prev.value === "from" || prev.value === "join")) {
      throw deny("reading a file by path is not available in a scope or fork", "file");
    }
  }
}

/**
 * Names that follow FROM, JOIN or a comma and are in `visible` (lower-cased name -> actual name).
 * This over-reports when a column in a select list shares a table's name; it does not under-report
 * a table named in a FROM clause.
 */
export function tablesReferenced(tokens: Token[], visible: Map<string, string>): string[] {
  const found = new Set<string>();
  for (const [i, token] of tokens.entries()) {
    if (token.kind !== "word" && token.kind !== "quoted") continue;
    const prev = tokens[i - 1];
    const next = tokens[i + 1];
    if (!prev || next?.value === "(" || next?.value === ".") continue;
    const follows = (prev.kind === "word" && (prev.value === "from" || prev.value === "join" || prev.value === "describe" || prev.value === "summarize")) || prev.value === ",";
    const actual = follows ? visible.get(token.value.toLowerCase()) : undefined;
    if (actual) found.add(actual);
  }
  return [...found].sort();
}
