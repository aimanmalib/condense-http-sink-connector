// Condense HTTP sink connector: reads Kafka topics and sends the records to an HTTP endpoint.
// Offsets are committed only after the endpoint answers 2xx (at-least-once delivery).
import "dotenv/config";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { Kafka, logLevel } from "kafkajs";
import { loadConfig, ConfigError } from "./src/config.js";
import { httpPoster } from "./src/http.js";
import { chunks, sendChunk } from "./src/sink.js";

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
const post = httpPoster(cfg.http);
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

async function main() {
  if (producer) await producer.connect();
  await consumer.connect();
  for (const topic of cfg.kafka.topics) await consumer.subscribe({ topic, fromBeginning: cfg.kafka.fromBeginning });
  log(`sending ${cfg.kafka.topics.join(", ")} to ${cfg.http.method} ${cfg.http.safeUrl} as ${cfg.sink.bodyFormat}, batch ${cfg.sink.batchSize}`);

  const report = setInterval(() => log(`delivered ${totals.delivered}, rejected ${totals.rejected}`), 30000);
  report.unref();

  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
      for (const chunk of chunks(batch.messages, cfg.sink.batchSize)) {
        if (!isRunning() || isStale()) return;
        const r = await sendChunk({
          messages: chunk,
          topic: batch.topic,
          partition: batch.partition,
          sink: cfg.sink,
          post,
          sleep,
          toDlq,
          log,
        });
        totals.delivered += r.delivered;
        totals.rejected += r.rejected;
        resolveOffset(chunk[chunk.length - 1].offset);
        await heartbeat();
      }
    },
  });
}

async function shutdown(signal) {
  log(`${signal}: stopping (delivered ${totals.delivered}, rejected ${totals.rejected})`);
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
