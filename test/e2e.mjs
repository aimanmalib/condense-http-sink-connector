// End-to-end check against a real Kafka broker (not part of `npm test`):
//   KAFKA_BROKERS=127.0.0.1:9092 node test/e2e.mjs
// Runs the connector as a child process three times against a local HTTP endpoint:
//   A. endpoint answers 503: nothing may be committed;
//   B. endpoint healthy: every record from A arrives (at-least-once), with the sink's own User-Agent;
//   C. one poison record answered 422 in single mode: it is dropped to the DLQ, the rest arrive, nothing from B is resent.
import { spawn } from "node:child_process";
import http from "node:http";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { Kafka, logLevel } from "kafkajs";

const brokers = process.env.KAFKA_BROKERS || "127.0.0.1:9092";
const run = Date.now();
const topic = `e2e.telematics.${run}`;
const dlq = `${topic}.dlq`;
const kafka = new Kafka({ clientId: "e2e", brokers: brokers.split(","), logLevel: logLevel.NOTHING });

let mode = "down";
const requests = [];
const server = http.createServer((req, res) => {
  let body = "";
  req.on("data", (c) => (body += c));
  req.on("end", () => {
    requests.push({ mode, ua: req.headers["user-agent"], ct: req.headers["content-type"], body });
    res.statusCode = mode === "down" ? 503 : body.includes("POISON") ? 422 : 200;
    res.end();
  });
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const url = `http://127.0.0.1:${server.address().port}/ingest`;

const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ topics: [{ topic, numPartitions: 2 }, { topic: dlq, numPartitions: 1 }], waitForLeaders: true });
const producer = kafka.producer();
await producer.connect();
const send = (vals) => producer.send({ topic, messages: vals.map((v, i) => ({ key: `v${i % 5}`, value: v })) });

function connector(extra) {
  const child = spawn(process.execPath, ["index.js"], {
    env: { ...process.env, KAFKA_BROKERS: brokers, INPUT_TOPICS: topic, KAFKA_GROUP_ID: `e2e-${run}`, HTTP_URL: url, START_FROM: "earliest", RETRIES: "2", RETRY_BACKOFF_MS: "50", BATCH_SIZE: "40", ...extra },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let out = "";
  child.stdout.on("data", (d) => (out += d));
  child.stderr.on("data", (d) => (out += d));
  return { stop: async () => { child.kill("SIGTERM"); await new Promise((r) => child.on("exit", r)); return out; } };
}
const seqs = (mode_) => requests.filter((r) => r.mode === mode_).flatMap((r) => r.body.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l)?.seq ?? JSON.parse(l)));

// A
await send(Array.from({ length: 250 }, (_, seq) => JSON.stringify({ seq, vehicleId: `V${seq % 5}`, speed: seq % 120 })));
let c = connector({});
await sleep(6000);
const logA = await c.stop();
assert.ok(requests.length > 0, "A: the connector never reached the endpoint");
console.log(`A ok: ${requests.length} requests, all answered 503`);

// B
mode = "up";
c = connector({});
for (let i = 0; i < 40 && new Set(seqs("up")).size < 250; i++) await sleep(250);
const logB = await c.stop();
const got = new Set(seqs("up"));
assert.equal(got.size, 250, `B: ${got.size}/250 records arrived\n${logA}\n${logB}`);
const upReqs = requests.filter((r) => r.mode === "up");
assert.ok(upReqs.every((r) => r.ua === "condense-http-sink/0.1.0" && r.ct === "application/x-ndjson"));
console.log(`B ok: 250/250 records in ${upReqs.length} requests (${seqs("up").length - 250} duplicates), UA ${upReqs[0].ua}`);

// C
mode = "poison";
await send([...Array.from({ length: 9 }, (_, i) => JSON.stringify({ seq: 1000 + i })), "POISON"]);
c = connector({ BODY_FORMAT: "single", DLQ_TOPIC: dlq });
for (let i = 0; i < 40 && requests.filter((r) => r.mode === "poison").length < 10; i++) await sleep(250);
await sleep(500);
const logC = await c.stop();
const poison = requests.filter((r) => r.mode === "poison");
assert.equal(poison.length, 10, `C: expected 10 requests (no resend of B), got ${poison.length}\n${logC}`);
assert.ok(/HTTP 422.*copied to/.test(logC), logC);
const dlqConsumer = kafka.consumer({ groupId: `e2e-dlq-${run}` });
await dlqConsumer.connect();
await dlqConsumer.subscribe({ topic: dlq, fromBeginning: true });
const dead = [];
await dlqConsumer.run({ eachMessage: async ({ message }) => dead.push(message) });
for (let i = 0; i < 40 && !dead.length; i++) await sleep(250);
await dlqConsumer.disconnect();
assert.equal(dead.length, 1);
assert.equal(dead[0].value.toString(), "POISON");
assert.equal(dead[0].headers["x-sink-status"].toString(), "422");
console.log(`C ok: 9 delivered one by one, POISON in ${dlq} with x-sink-status 422, nothing from B resent`);

await producer.disconnect();
await admin.deleteTopics({ topics: [topic, dlq] }).catch(() => {});
await admin.disconnect();
server.close();
console.log("e2e passed");
