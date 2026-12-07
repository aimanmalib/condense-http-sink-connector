// Condense HTTP sink connector: reads Kafka topics or a NATS JetStream stream and sends the records to an HTTP endpoint.
// A record is marked done in the broker only after the endpoint answers 2xx (at-least-once delivery).
import "dotenv/config";
import { readFileSync } from "node:fs";
import { loadConfig, ConfigError } from "./src/config.js";
import { httpPoster } from "./src/http.js";
import { Metrics, serveMetrics } from "./src/metrics.js";

const { version } = JSON.parse(readFileSync(new URL("./package.json", import.meta.url), "utf8"));
const log = (msg) => console.log(`[${new Date().toISOString()}] ${msg}`);

let cfg;
try {
  cfg = loadConfig(process.env, version);
} catch (err) {
  if (err instanceof ConfigError) {
    console.error(`config error: ${err.message}`);
    process.exit(2);
  }
  throw err;
}

const stopping = new AbortController(); // aborts in-flight requests and retry waits on shutdown
const metrics = new Metrics(version);
const httpPost = httpPoster(cfg.http, globalThis.fetch, stopping.signal, log);
async function post(request) {
  const answer = await httpPost(request);
  for (const a of answer.attempts) metrics.request(a.status, a.ms);
  return answer;
}
const totals = { delivered: 0, rejected: 0 };
const stops = []; // what each source wants done before the process leaves
for (const warning of cfg.warnings) log(`warning: ${warning}`);

async function shutdown(signal) {
  if (stopping.signal.aborted) return;
  log(`${signal}: stopping (delivered ${totals.delivered}, rejected ${totals.rejected})`);
  stopping.abort();
  // A stop hook that fails or hangs (a broker that is gone) does not keep the process alive.
  setTimeout(() => process.exit(0), 10000).unref();
  for (const stop of stops) await stop().catch((err) => log(`while stopping: ${err.message}`));
  process.exit(0);
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

async function main() {
  if (cfg.metrics.port) {
    await serveMetrics(cfg.metrics.port, metrics, cfg.metrics.host);
    log(`metrics on :${cfg.metrics.port}/metrics, health on :${cfg.metrics.port}/healthz`);
  }
  // Only the client of the broker in use is loaded.
  const { run } = cfg.source === "nats" ? { run: (await import("./src/nats.js")).runNats } : { run: (await import("./src/kafka.js")).runKafka };
  const source = await run({ cfg, log, metrics, post, stopping, totals, onStop: (stop) => stops.push(stop) });
  await source.done;
}

main().catch((err) => {
  if (stopping.signal.aborted) return;
  console.error(`fatal: ${err.message}`);
  process.exit(1);
});
