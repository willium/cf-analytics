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

test("siblings pin one snapshot across writes and replay against the new input only on approval", async () => {
  const snapshot = await db.snapshot();
  const first = await db.fork({ name: "a", snapshot });
  await db.query("INSERT INTO orders VALUES (2)");
  const second = await db.fork({ name: "b", snapshot });
  for (const { id } of [first, second]) {
    await db.forkQuery({ id, sql: "CREATE TABLE totals AS SELECT sum(n) AS n FROM orders" });
    expect((await db.forkQuery({ id, sql: "FROM totals" })).rows).toEqual([{ n: 1 }]);
  }
  await expect(db.promote({ id: first.id })).rejects.toMatchObject({ code: "stale" });
  expect(await db.promote({ id: first.id, onStale: "rerun" })).toMatchObject({ rerun: true });
  expect((await db.query("FROM totals")).rows).toEqual([{ n: 3 }]);
  await expect(db.promote({ id: second.id })).rejects.toMatchObject({ code: "conflict" });
});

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

test("two scheduler deliveries for a slot start just one run", async () => {
  const start = () => db.jobBegin({ job: "sync", kind: "scheduled", slot: "2026-12-05T12:00" });
  const runs = await Promise.all([start(), start()]);
  expect(runs.filter(r => r.run)).toHaveLength(1);
});

test("a promotion publishes every table in one catalog snapshot", async () => {
  const fork = await db.fork({ name: "pair", admin: true });
  await db.forkQuery({ id: fork.id, sql: "CREATE TABLE a AS SELECT 1 AS x; CREATE TABLE b AS SELECT 2 AS y" });
  const before = await db.snapshot();
  const result = await db.promote({ id: fork.id, tables: ["a", "b"] });
  const after = await db.snapshots({ since: before });
  const published = after.filter(s => s.changes.tables_created?.some(t => t.startsWith("main.")));
  expect(published.map(s => s.id)).toEqual([result.snapshot]);
  expect(published[0]?.changes.tables_created?.sort()).toEqual(["main.a", "main.b"]);
});

test("expiry deletes the files a fork wrote and leaves the shared tables readable", async () => {
  const fork = await db.fork({ name: "scratch", ttl: "1 minute" });
  await db.forkQuery({ id: fork.id, sql: "CREATE TABLE big AS SELECT range AS n FROM range(1000)" });
  now += 60000;
  await db.sweep();
  const info = await db.forkInfo({ id: fork.id });
  expect(info.status).toBe("expired");
  expect(info.filesRemoved).toBeGreaterThan(0);
  expect((await db.query("FROM orders")).rows).toEqual([{ n: 1 }]);
});
