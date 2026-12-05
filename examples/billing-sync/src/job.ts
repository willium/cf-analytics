import { Job } from "cf-analytics";

export interface Invoice { seq: number; invoice_id: string; day: string; cents: number }

export function invoiceSync(source: Invoice[]) {
  return Job.define("invoice-sync", {
    schedule: "*/15 * * * *",
    publishes: ["invoices"],
    checks: ["unique_invoice_ids"],
    freshness: "30 minutes",
    async run({ fork, state, range }) {
      const cursor = Number(state.get("cursor") ?? 0);
      const page = source.filter(row => range
        ? Date.parse(row.day) >= Date.parse(range.from) && Date.parse(row.day) < Date.parse(range.to)
        : row.seq > cursor);
      // A private replacement starts from the pinned shared table. Backfill replaces its slice.
      await fork.query("CREATE TABLE staged_invoices AS FROM invoices");
      if (range) await fork.query("DELETE FROM staged_invoices WHERE day >= $1::TIMESTAMP AND day < $2::TIMESTAMP", [range.from, range.to]);
      for (const row of page) {
        await fork.query("INSERT INTO staged_invoices VALUES ($1, $2, $3)", [row.invoice_id, row.day, row.cents]);
      }
      await fork.query("CREATE TABLE invoices AS FROM staged_invoices");
      if (!range && page.length) state.set("cursor", Math.max(...page.map(row => row.seq)));
    },
  });
}
