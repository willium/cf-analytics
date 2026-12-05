import { AnalyticsError } from "./errors.ts";
import { Jobs, type JobDefinition } from "./jobs.ts";
import type { Access, Diff, ForkInfo, ForkLog, ForkOptions, Params, PromoteOptions, PromoteResult, QueryResult, ScopeVars } from "./types.ts";

export { AnalyticsError, Jobs };
export { Job } from "./jobs.ts";
export type * from "./types.ts";

export interface AnalyticsEnv {
  ANALYTICS_URL: string;
  ANALYTICS_TOKEN: string;
}

/** A trusted application's handle to the local engine. Keep the token on the server. */
export class Analytics {
  private readonly url: URL;
  private readonly token: string;

  private constructor(url: string, token: string) {
    this.url = new URL("/rpc", url);
    this.token = token;
  }

  static connect(options: { url: string; token: string }) {
    return new Analytics(options.url, options.token);
  }

  static fromEnv(env: AnalyticsEnv) {
    return Analytics.connect({ url: env.ANALYTICS_URL, token: env.ANALYTICS_TOKEN });
  }

  static jobs(db: Analytics, definitions: JobDefinition[]) {
    return new Jobs(db, definitions);
  }

  async call<T>(op: string, args: object): Promise<T> {
    const response = await fetch(this.url, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${this.token}` },
      body: JSON.stringify({ op, args }),
    });
    const result = await response.json();
    if (!response.ok) throw new AnalyticsError(result.code, result.message, result.details);
    return result as T;
  }

  async snapshot() {
    return (await this.call<{snapshot: number}>("snapshot", {})).snapshot;
  }

  query(sql: string, params?: Params) {
    return this.call<QueryResult>("query", { sql, params });
  }

  setPolicy(table: string, predicate: string | null) {
    return this.call("policy.set", { table, predicate });
  }

  defineCheck(name: string, sql: string) {
    return this.call("check.define", { name, sql });
  }

  scope(options: ScopeVars & { access?: Access }) {
    const { access = "read", ...scope } = options;
    return {
      query: (sql: string, params?: Params) => this.call<QueryResult>("scope.query", { scope, sql, params }),
      fork: (options: ForkOptions) => this.openFork({ ...options, scope, access }),
    };
  }

  async openFork(options: ForkOptions & { scope?: ScopeVars; access?: Access; parent?: string }) {
    const info = await this.call<ForkInfo>("fork.open", options);
    return new Fork(this, info);
  }

  approve(id: string, options: PromoteOptions) {
    return this.call<PromoteResult>("fork.promote", { ...options, id, admin: true });
  }
}

export class Fork {
  readonly db: Analytics;
  readonly id: string;
  readonly base: number;

  constructor(db: Analytics, info: ForkInfo) {
    this.db = db;
    this.id = info.id;
    this.base = info.base;
  }

  query(sql: string, params?: Params) {
    return this.db.call<QueryResult>("fork.query", { id: this.id, sql, params });
  }

  fork(options: ForkOptions): Promise<Fork> {
    return this.db.openFork({ ...options, parent: this.id });
  }

  diff() { return this.db.call<Diff>("fork.diff", { id: this.id }); }
  log() { return this.db.call<ForkLog>("fork.log", { id: this.id }); }
  requestPromote(options: PromoteOptions) {
    return this.db.call<ForkInfo>("fork.request", { ...options, id: this.id });
  }
  promote(options: PromoteOptions) {
    return this.db.call<PromoteResult>("fork.promote", { ...options, id: this.id });
  }
  discard() { return this.db.call<ForkInfo>("fork.discard", { id: this.id }); }
}
