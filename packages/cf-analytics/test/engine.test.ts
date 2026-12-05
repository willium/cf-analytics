import { afterEach, beforeEach, expect, test } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Engine } from "../src/engine/engine.ts";

let dir: string, db: Engine, now: number;
beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "lake-test-"));
  now = Date.now();
  db = await Engine.open({ dataDir: dir, now: () => now });
  await db.query("CREATE TABLE orders AS SELECT 1 AS n");
});
afterEach(async () => { await db.close(); await rm(dir, { recursive: true, force: true }); });

test("fork state and pinned data survive restart, expiry closes the whole family", async () => {
  const fork = await db.fork({ name: "parent", ttl: "1 minute", budget: { seconds: 10 } });
  const child = await db.fork({ name: "child", parent: fork.id, budget: { seconds: 4 } });
  await db.forkQuery({ id: child.id, sql: "CREATE TABLE kept AS FROM orders" });
  await db.query("INSERT INTO orders VALUES (2)");
  await db.close();
  db = await Engine.open({ dataDir: dir, now: () => now });
  expect((await db.forkQuery({ id: child.id, sql: "FROM kept" })).rows).toEqual([{ n: 1 }]);
  expect((await db.forkQuery({ id: child.id, sql: "FROM orders" })).rows).toEqual([{ n: 1 }]);
  now += 60000;
  await db.sweep();
  expect((await db.forkInfo({ id: child.id })).status).toBe("expired");
  await expect(db.forkQuery({ id: fork.id, sql: "FROM orders" })).rejects.toMatchObject({ code: "fork_closed" });
});
