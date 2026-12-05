import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { serve } from "../packages/cf-analytics/src/engine/index.ts";

type Service = Awaited<ReturnType<typeof serve>>;
export async function withDatabase(run: (service: Service) => Promise<void>) {
  const dir = await mkdtemp(join(tmpdir(), "cf-analytics-demo-"));
  try {
    const service = await serve({ dataDir: dir });
    try { await run(service); }
    finally { await service.close(); }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
