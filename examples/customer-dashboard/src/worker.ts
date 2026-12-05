import { Analytics, type AnalyticsEnv } from "cf-analytics";

/** The application supplies a verified session, including its organization ID. */
export async function dashboard(env: AnalyticsEnv, session: { orgId: string }) {
  const scope = Analytics.fromEnv(env).scope({ tenant: session.orgId, access: "read" });
  const { rows } = await scope.query(`
    SELECT c.plan, count(*) AS orders, sum(o.cents) AS revenue_cents
      FROM orders o JOIN customers c USING (customer_id)
     GROUP BY c.plan ORDER BY c.plan
  `);
  return Response.json(rows);
}
