import assert from "node:assert/strict";
import { compareThresholds } from "../src/analysis.ts";
import { withDatabase } from "../../local.ts";

await withDatabase(async ({ db }) => {
  await db.query("CREATE TABLE orders AS SELECT i AS order_id, i * 10 AS amount FROM range(1, 11) t(i)");
  await db.defineCheck("valid_amounts", "SELECT * FROM qualifying_orders WHERE amount IS NULL OR amount < 0");
  const { summaries, publication } = await compareThresholds(db, 40);
  assert.equal(new Set(summaries.map(s => s.snapshot)).size, 1);
  assert.deepEqual(summaries.map(s => s.matching), [10, 9, 8, 7, 6, 5, 4, 3]);
  assert.deepEqual((await db.query("SELECT count(*) AS n FROM qualifying_orders")).rows, [{ n: 7 }]);
  console.table(summaries);
  console.log("Published", publication.tables, "at snapshot", publication.snapshot);
});
