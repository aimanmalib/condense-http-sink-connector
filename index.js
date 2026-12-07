// Condense HTTP sink connector: reads Kafka topics and sends the records to an HTTP endpoint.
// Offsets are committed only after the endpoint answers 2xx (at-least-once delivery).
import "dotenv/config";
import { readFileSync } from "node:fs";
import { Kafka, logLevel } from "kafkajs";
import { loadConfig, ConfigError } from "./src/config.js";
import { httpPoster } from "./src/http.js";
import { chunks, sendChunk, RejectedError, StoppingError } from "./src/sink.js";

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

const kafka = new Kafka({
  clientId: cfg.kafka.clientId,
  brokers: cfg.kafka.brokers,
  ssl: cfg.kafka.ssl,
  sasl: cfg.kafka.username ? { mechanism: cfg.kafka.saslMechanism, username: cfg.kafka.username, password: cfg.kafka.password } : undefined,
  connectionTimeout: 5000,
  requestTimeout: 30000,
  logLevel: logLevel.WARN,
});

const consumer = kafka.consumer({ groupId: cfg.kafka.groupId });
const producer = cfg.sink.dlqTopic ? kafka.producer() : null;
const stopping = new AbortController(); // aborts in-flight requests and retry waits on shutdown
const post = httpPoster(cfg.http, globalThis.fetch, stopping.signal);
const totals = { delivered: 0, rejected: 0 };

async function toDlq(messages, status, topic, partition) {
  await producer.send({
    topic: cfg.sink.dlqTopic,
    messages: messages.map((m) => ({
      key: m.key,
      value: m.value,
      headers: { ...m.headers, "x-sink-status": String(status), "x-sink-source": `${topic}/${partition}/${m.offset}` },
    })),
  });
}

// Waits between retries in slices of at most 3 s, sending a group heartbeat after each slice so a long backoff does not
// get the consumer evicted, and gives up at once when the connector is stopping.
function waiter(heartbeat) {
  return async (ms) => {
    let left = ms;
    do {
      if (stopping.signal.aborted) throw new StoppingError("stopping");
      const slice = Math.min(left, 3000);
      await new Promise((resolve) => {
        const t = setTimeout(resolve, slice);
        stopping.signal.addEventListener("abort", () => (clearTimeout(t), resolve()), { once: true });
      });
      left -= slice;
      await heartbeat();
    } while (left > 0);
    if (stopping.signal.aborted) throw new StoppingError("stopping");
  };
}

async function main() {
  if (producer) await producer.connect();
  await consumer.connect();
  for (const topic of cfg.kafka.topics) await consumer.subscribe({ topic, fromBeginning: cfg.kafka.fromBeginning });
  log(`sending ${cfg.kafka.topics.join(", ")} to ${cfg.http.method} ${cfg.http.safeUrl} as ${cfg.sink.bodyFormat}, batch ${cfg.sink.batchSize}`);

  const report = setInterval(() => log(`delivered ${totals.delivered}, rejected ${totals.rejected}`), 30000);
  report.unref();

  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary, isRunning, isStale }) => {
      for (const chunk of chunks(batch.messages, cfg.sink.batchSize)) {
        if (!isRunning() || isStale() || stopping.signal.aborted) return;
        let r;
        try {
          r = await sendChunk({
            messages: chunk,
            topic: batch.topic,
            partition: batch.partition,
            sink: cfg.sink,
            post,
            sleep: waiter(heartbeat),
            toDlq,
            log,
            beat: heartbeat,
          });
        } catch (err) {
          if (err instanceof StoppingError || stopping.signal.aborted) return; // not committed: sent again after restart
          if (err instanceof RejectedError) {
            // ON_REJECT=stop: keep what was delivered, then exit so the failure is visible instead of retried forever.
            await commitOffsetsIfNecessary().catch(() => undefined);
            log(`${err.message}; ON_REJECT=stop, exiting. Fix the record or the endpoint, or set ON_REJECT=drop.`);
            process.exit(1);
          }
          throw err; // DeliveryError: kafkajs restarts the consumer from the last committed offset
        }
        totals.delivered += r.delivered;
        totals.rejected += r.rejected;
        resolveOffset(chunk[chunk.length - 1].offset);
        await heartbeat();
      }
    },
  });
}

async function shutdown(signal) {
  if (stopping.signal.aborted) return;
  log(`${signal}: stopping (delivered ${totals.delivered}, rejected ${totals.rejected})`);
  stopping.abort();
  await consumer.disconnect().catch(() => undefined);
  if (producer) await producer.disconnect().catch(() => undefined);
  process.exit(0);
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

consumer.on(consumer.events.CRASH, ({ payload }) => {
  log(`consumer error: ${payload.error.message}${payload.restart ? "; restarting from the last committed offset" : ""}`);
  if (!payload.restart) process.exit(1);
});

main().catch((err) => {
  console.error(`fatal: ${err.message}`);
  process.exit(1);
});
