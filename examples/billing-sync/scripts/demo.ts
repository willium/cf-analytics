import assert from "node:assert/strict";
import { Analytics } from "cf-analytics";
import { withDatabase } from "../../local.ts";
import { invoiceSync } from "../src/job.ts";

await withDatabase(async ({ db }) => {
  await db.query("CREATE TABLE invoices (invoice_id VARCHAR, day DATE, cents INTEGER)");
  await db.defineCheck("unique_invoice_ids", "SELECT invoice_id FROM invoices GROUP BY 1 HAVING count(*) > 1");
  const source = [{ seq: 1, invoice_id: "a", day: "2026-11-01", cents: 1800 }];
  const jobs = Analytics.jobs(db, [invoiceSync(source)]);
  const first = await jobs.run("invoice-sync");
  assert.equal(first.status, "succeeded", first.error);
  source.push({ seq: 2, invoice_id: "a", day: "2026-11-02", cents: 2400 });
  const failed = await jobs.run("invoice-sync");
  assert.equal(failed.status, "failed");
  assert.deepEqual((await db.query("SELECT invoice_id FROM invoices")).rows, [{ invoice_id: "a" }]);
  source[1]!.invoice_id = "b";
  const scheduled = new Date("2026-11-03T12:00:00Z");
  const [retry] = await jobs.tick(scheduled);
  assert.equal(retry?.rows, 2, retry?.error);
  assert.deepEqual(await jobs.tick(scheduled), []);
  const history = await jobs.backfill("invoice-sync", { from: "2026-11-01", to: "2026-11-03", step: "1 day" });
  assert.deepEqual(history.map(r => r.status), ["succeeded", "succeeded"]);
  console.table((await jobs.runs()).map(({ id, kind, status, rows, snapshot }) => ({ id, kind, status, rows, snapshot })));
  console.table(await jobs.freshness());
});
