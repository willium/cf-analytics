import { serve } from "./index.ts";

if (!process.env.ANALYTICS_TOKEN) throw new Error("Set ANALYTICS_TOKEN to a local development secret.");
const service = await serve({ dataDir: process.env.DATA_DIR || ".data", port: Number(process.env.PORT || 8788), token: process.env.ANALYTICS_TOKEN });
console.log(`Listening at ${service.url}`);
process.once("SIGINT", () => void service.close());
process.once("SIGTERM", () => void service.close());
