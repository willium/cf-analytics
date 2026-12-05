import assert from "node:assert/strict";
import { withDatabase } from "../../local.ts";
import { dashboard } from "../src/worker.ts";

await withDatabase(async ({ db, url, token }) => {
  await db.query(`
    CREATE TABLE customers (tenant_id VARCHAR, customer_id INT, plan VARCHAR);
    INSERT INTO customers VALUES ('acme', 1, 'team'), ('harbor', 1, 'pro');
    CREATE TABLE orders (tenant_id VARCHAR, customer_id INT, cents INT);
    INSERT INTO orders VALUES ('acme', 1, 1800), ('acme', 1, 2400), ('harbor', 1, 900)
  `);
  for (const table of ["customers", "orders"]) await db.setPolicy(table, "tenant_id = $tenant");
  const env = { ANALYTICS_URL: url, ANALYTICS_TOKEN: token };
  for (const [orgId, expected] of [
    ["acme", [{ plan: "team", orders: 2, revenue_cents: 4200 }]],
    ["harbor", [{ plan: "pro", orders: 1, revenue_cents: 900 }]],
  ] as const) {
    const response = await dashboard(env, { orgId });
    const rows = await response.json();
    assert.deepEqual(rows, expected);
    console.log(orgId, rows);
  }
});
