import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import type { AddressInfo } from "node:net";
import { Analytics } from "../index.ts";
import { AnalyticsError } from "../errors.ts";
import { Engine, type EngineOptions } from "./engine.ts";

/** The bearer credential grants full local database access. Only listen on loopback. */
export async function serve(options: EngineOptions & { port?: number; token?: string }) {
  const engine = await Engine.open(options);
  const token = options.token || randomUUID();
  const server = createServer(async (req, res) => {
    res.setHeader("Content-Type", "application/json");
    try {
      if (req.method !== "POST" || req.url !== "/rpc") throw new AnalyticsError("not_found", "Use POST /rpc");
      if (req.headers.authorization !== `Bearer ${token}`) throw new AnalyticsError("unauthorized", "Invalid engine token");
      const chunks: Buffer[] = [];
      let bytes = 0;
      for await (const chunk of req) {
        bytes += chunk.length;
        if (bytes > 1_048_576) throw new AnalyticsError("bad_request", "RPC body exceeds one MiB");
        chunks.push(chunk);
      }
      const { op, args } = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      res.end(JSON.stringify(await engine.call(op, args)));
    } catch (error) {
      const failure = error instanceof AnalyticsError ? error : new AnalyticsError("bad_request", String(error));
      res.statusCode = failure.status;
      res.end(JSON.stringify(failure));
    }
  });
  try {
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(options.port ?? 0, "127.0.0.1", resolve);
    });
  } catch (error) {
    await engine.close();
    throw error;
  }
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const timer = setInterval(() => { void engine.sweep().catch(console.error); }, 60000);
  return { url, token, db: Analytics.connect({ url, token }), async close() {
    clearInterval(timer);
    await new Promise<void>(resolve => server.close(() => resolve()));
    await engine.close();
  } };
}
