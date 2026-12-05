import type { Analytics, Fork } from "./index.ts";
import type { Duration, Freshness, PromoteResult, RunKind, RunRecord } from "./types.ts";
import { cronMatches, parseDuration } from "./util.ts";

type Range = { from: string; to: string };
interface JobContext {
  fork: Fork;
  state: { get(key: string): unknown; set(key: string, value: unknown): void };
  range?: Range;
}
export interface JobDefinition {
  name: string;
  schedule: string;
  publishes: string[];
  checks: string[];
  freshness: Duration;
  run(context: JobContext): Promise<void>;
}
export const Job = {
  define(name: string, options: Omit<JobDefinition, "name">): JobDefinition {
    return { ...options, name };
  },
};

export class Jobs {
  private db: Analytics;
  private definitions: JobDefinition[];

  constructor(db: Analytics, definitions: JobDefinition[]) {
    this.db = db;
    this.definitions = definitions;
  }

  private async execute(name: string, kind: RunKind, range?: Range, slot?: string) {
    const job = this.definitions.find(d => d.name === name);
    if (!job) throw new Error(`Unknown job ${name}`);
    const { run, state } = await this.db.call<{run: RunRecord | null; state: Record<string, unknown>}>(
      "job.begin", { job: name, kind, range, slot },
    );
    if (!run) return null;
    const changes: Record<string, unknown> = {};
    let fork: Fork | undefined;
    let publication: PromoteResult;
    let rows: number;
    try {
      fork = await this.db.openFork({ name: `${name}/${run.id}` });
      await job.run({ fork, range, state: {
        get: key => Object.hasOwn(changes, key) ? changes[key] : state[key],
        set: (key, value) => { changes[key] = value; },
      } });
      const diff = await fork.diff();
      rows = job.publishes.reduce((sum, t) => sum + (diff.rows[t] ?? 0), 0);
      publication = await this.db.call<PromoteResult>("fork.promote", {
        id: fork.id, tables: job.publishes, checks: job.checks, job: { name, state: changes },
      });
    } catch (error) {
      if (fork) await fork.discard();
      return this.db.call<RunRecord>("job.finish", {
        id: run.id, fork: fork?.id, status: "failed", error: String(error),
      });
    }
    return this.db.call<RunRecord>("job.finish", {
      id: run.id, fork: fork.id, status: "succeeded", published: publication.tables,
      snapshot: publication.snapshot, rows, cost: publication.cost,
    });
  }

  async run(name: string) {
    return (await this.execute(name, "manual"))!;
  }

  /** Called by a scheduler with its scheduled instant (UTC). */
  async tick(at: Date) {
    const slot = at.toISOString().slice(0, 16);
    const results = [];
    for (const job of this.definitions.filter(j => cronMatches(j.schedule, at))) {
      const run = await this.execute(job.name, "scheduled", undefined, slot);
      if (run) results.push(run);
    }
    return results;
  }

  async backfill(name: string, options: Range & { step: Duration }) {
    const start = Date.parse(options.from), end = Date.parse(options.to);
    const step = parseDuration(options.step);
    if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start || step < 1) throw new Error("Invalid backfill range or step");
    const runs: RunRecord[] = [];
    for (let from = start; from < end; from += step) {
      const range = { from: new Date(from).toISOString(), to: new Date(Math.min(from + step, end)).toISOString() };
      const run = (await this.execute(name, "backfill", range))!;
      runs.push(run);
      if (run.status === "failed") break;
    }
    return runs;
  }

  runs(job?: string) { return this.db.call<RunRecord[]>("job.runs", { job }); }
  freshness() { return this.db.call<Freshness[]>("job.freshness", { jobs: this.definitions }); }
}
