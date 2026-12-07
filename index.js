// Condense HTTP sink connector: reads Kafka topics and sends the records to an HTTP endpoint.
// Offsets are committed only after the endpoint answers 2xx (at-least-once delivery).
import "dotenv/config";
import { readFileSync } from "node:fs";
import { Kafka, logLevel, Partitioners } from "kafkajs";
import { loadConfig, ConfigError } from "./src/config.js";
import { httpPoster } from "./src/http.js";
import { chunks, recordBytes, sendChunk, RejectedError, StoppingError } from "./src/sink.js";
import { Metrics, serveMetrics } from "./src/metrics.js";
import { permanentKafkaError } from "./src/startup.js";
import { waiter } from "./src/wait.js";
import { StartPositions } from "./src/pin.js";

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
const producer = cfg.sink.dlqTopic ? kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner }) : null;
const stopping = new AbortController(); // aborts in-flight requests and retry waits on shutdown
const metrics = new Metrics(version);
const httpPost = httpPoster(cfg.http, globalThis.fetch, stopping.signal, log);
async function post(request) {
  const answer = await httpPost(request);
  for (const a of answer.attempts) metrics.request(a.status, a.ms);
  return answer;
}
const totals = { delivered: 0, rejected: 0 };
// Where each partition's next batch should start; a batch that does not continue from there gets its start committed.
const starts = new StartPositions();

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

// Retries a start-up step while Kafka or the topic is not there yet (common when the connector starts first), up to
// STARTUP_TIMEOUT_S in total, then exits so the platform shows the failure instead of a connector that waits for ever.
const startedAt = Date.now();
async function untilReady(what, fn) {
  for (;;) {
    try {
      return await fn();
    } catch (err) {
      if (stopping.signal.aborted) throw err;
      if (permanentKafkaError(err)) throw new Error(`${what}: ${err.type || err.name}: ${err.message} (fix credentials or ACLs)`);
      const limit = cfg.sink.startupTimeoutMs;
      if (limit && Date.now() - startedAt > limit) throw new Error(`${what}: still failing after ${limit / 1000} s: ${err.message}`);
      log(`waiting for ${what}: ${err.type || err.message}; retrying in 5 s`);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

async function main() {
  if (cfg.metrics.port) {
    await serveMetrics(cfg.metrics.port, metrics, cfg.metrics.host);
    log(`metrics on :${cfg.metrics.port}/metrics, health on :${cfg.metrics.port}/healthz`);
  }
  if (producer) await untilReady("Kafka (DLQ producer)", () => producer.connect());
  await untilReady("Kafka", () => consumer.connect());
  const admin = kafka.admin();
  await untilReady("Kafka (admin)", () => admin.connect());
  // fetchTopicMetadata (not listTopics, which silently hides topics this user may not read): a missing topic is
  // UNKNOWN_TOPIC_OR_PARTITION and is waited for; a forbidden one is TOPIC_AUTHORIZATION_FAILED and stops at once.
  await untilReady(`topic(s) ${cfg.kafka.topics.join(", ")}`, () => admin.fetchTopicMetadata({ topics: cfg.kafka.topics }));
  await admin.disconnect();
  for (const topic of cfg.kafka.topics) await consumer.subscribe({ topic, fromBeginning: cfg.kafka.fromBeginning });
  log(`sending ${cfg.kafka.topics.join(", ")} to ${cfg.http.method} ${cfg.http.safeUrl} as ${cfg.sink.bodyFormat}, batch ${cfg.sink.batchSize}`);

  const report = setInterval(() => log(`delivered ${totals.delivered}, rejected ${totals.rejected}`), 30000);
  report.unref();

  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary, uncommittedOffsets, isRunning, isStale }) => {
      // kafkajs keeps a start position it looked up itself (START_FROM, or a reset after OFFSET_OUT_OF_RANGE) in memory
      // only: after a restart or a rebalance it would look it up again and skip every record it fetched and could not
      // deliver. Committing the offset of the batch's first record, not sent yet, pins the position (src/pin.js).
      // `fetchedOffset` (kafkajs 2.2.4, not in its typings) is where kafkajs fetched from: at or before the first record.
      const tp = `${batch.topic}/${batch.partition}`;
      const at = batch.fetchedOffset ?? batch.messages[0]?.offset;
      if (at !== undefined && starts.needsCommit(tp, at)) {
        await commitOffsetsIfNecessary({ topics: [{ topic: batch.topic, partitions: [{ partition: batch.partition, offset: at }] }] });
        starts.committed(tp, at);
      }
      const measure = (m) => recordBytes(m, batch.topic, batch.partition, cfg.sink);
      for (const chunk of chunks(batch.messages, cfg.sink.batchSize, cfg.sink.batchMaxBytes, measure)) {
        if (!isRunning() || isStale() || stopping.signal.aborted) return;
        try {
          await sendChunk({
            messages: chunk,
            topic: batch.topic,
            partition: batch.partition,
            sink: cfg.sink,
            post,
            sleep: waiter(stopping.signal, heartbeat),
            toDlq,
            log,
            beat: heartbeat,
            onDone: (messages, outcome) => {
              const n = messages.length;
              totals[outcome] += n;
              metrics.records(batch.topic, outcome === "delivered" ? n : 0, outcome === "rejected" ? n : 0);
              resolveOffset(messages[n - 1].offset);
              starts.done(tp, messages[n - 1].offset);
            },
          });
        } catch (err) {
          if (err instanceof StoppingError || stopping.signal.aborted) return; // not committed: sent again after restart
          if (err instanceof RejectedError) {
            // ON_REJECT=stop: commit what was delivered, up to the bad record, then exit so the failure is visible instead of
            // retried for ever. (Called without offsets, kafkajs commits only on an auto-commit interval, which is off.)
            await commitOffsetsIfNecessary(uncommittedOffsets()).catch((e) => log(`commit before exit failed: ${e.message}`));
            log(`${err.message}; ON_REJECT=stop, exiting. Fix the record or the endpoint, or set ON_REJECT=drop.`);
            process.exit(1);
          }
          throw err; // DeliveryError: kafkajs restarts the consumer from the last committed offset
        }
        resolveOffset(chunk[chunk.length - 1].offset); // every request of the chunk was delivered or dropped (onDone did it already)
        starts.done(tp, chunk[chunk.length - 1].offset);
        await heartbeat();
      }
      // Every record is done: mark the batch's trailing transaction markers done too, as kafkajs's auto-resolve would, so
      // the next batch starts where `starts` expects it to.
      resolveOffset(batch.lastOffset());
      starts.done(tp, batch.lastOffset());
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

consumer.on(consumer.events.GROUP_JOIN, () => {
  metrics.up = true;
  starts.clear();
});
for (const e of [consumer.events.DISCONNECT, consumer.events.STOP]) consumer.on(e, () => (metrics.up = false));
consumer.on(consumer.events.CRASH, ({ payload }) => {
  metrics.up = false;
  log(`consumer error: ${payload.error.message}${payload.restart ? "; restarting from the last committed offset" : ""}`);
  if (!payload.restart) process.exit(1);
});

main().catch((err) => {
  console.error(`fatal: ${err.message}`);
  process.exit(1);
});
