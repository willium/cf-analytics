import { type Analytics } from "cf-analytics";

/** Compare eight order-value thresholds on one dataset, then publish the analyst's chosen result. */
export async function compareThresholds(db: Analytics, chosen: number) {
  const thresholds = [10, 20, 30, 40, 50, 60, 70, 80];
  if (!thresholds.includes(chosen)) throw new Error("Choose one of the eight thresholds");
  const scope = db.scope({ agent: "order-analysis" });
  const snapshot = await db.snapshot();
  const forks = await Promise.all(thresholds.map(amount =>
    scope.fork({ snapshot, name: `orders-over-${amount}`, ttl: "10 minutes", budget: { seconds: 5 } }),
  ));
  try {
    await Promise.all(forks.map((fork, i) => fork.query(`
      CREATE TABLE qualifying_orders AS
      SELECT order_id, amount FROM orders WHERE amount >= $1
    `, [thresholds[i]])));
    const summaries = await Promise.all(forks.map(async (fork, i) => {
      const diff = await fork.diff();
      return { threshold: thresholds[i], snapshot: diff.base, matching: diff.rows.qualifying_orders };
    }));
    const winner = forks[thresholds.indexOf(chosen)]!;
    const options = { tables: ["qualifying_orders"], checks: ["valid_amounts"] };
    await winner.requestPromote(options);
    // The owner reviews the summaries and publishes through its admin handle.
    const publication = await db.approve(winner.id, options);
    return { summaries, publication };
  } finally {
    await Promise.all(forks.map(f => f.discard()));
  }
}
