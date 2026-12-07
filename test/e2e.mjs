// End-to-end check against a real Kafka broker (not part of `npm test`):
//   KAFKA_BROKERS=127.0.0.1:9092 node test/e2e.mjs
// Runs the connector as a child process nine times against a local HTTP endpoint:
//   A. endpoint answers 503: nothing may be committed;
//   B. endpoint healthy: every record from A arrives (at-least-once), gzipped and signed, with an idempotency key and the
//      sink's own User-Agent, and /metrics + /healthz report it;
//   C. one poison record answered 422 inside an ndjson batch: the batch is resent record by record, the poison lands in the
//      DLQ, the other nine arrive, nothing from B is resent;
//   D. ON_REJECT=stop: the connector exits with code 1 on a poison record that follows three good ones in the same batch;
//      started again, it does not send the three good ones a second time;
//   E. START_FROM=latest and a new group: records fetched while the endpoint answers 401 still arrive after a restart;
//   F. the same after kafkajs moved the position itself (OFFSET_OUT_OF_RANGE: the records it was retrying were deleted).
// Step A also checks that SIGTERM during retries stops the connector within 5 s.
import { spawn } from "node:child_process";
import http from "node:http";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { Kafka, logLevel } from "kafkajs";
import { verify } from "../src/sign.js";

const { version } = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));

const brokers = process.env.KAFKA_BROKERS || "127.0.0.1:9092";
const run = Date.now();
const topic = `e2e.telematics.${run}`;
const dlq = `${topic}.dlq`;
const kafka = new Kafka({ clientId: "e2e", brokers: brokers.split(","), logLevel: logLevel.NOTHING });

let mode = "down";
const requests = [];
const server = http.createServer((req, res) => {
  const body = [];
  req.on("data", (c) => body.push(c));
  req.on("end", () => {
    const raw = Buffer.concat(body);
    const text = req.headers["content-encoding"] === "gzip" ? gunzipSync(raw).toString() : raw.toString();
    requests.push({ mode, ua: req.headers["user-agent"], ct: req.headers["content-type"], body: text, raw, sig: req.headers["x-signature"], key: req.headers["idempotency-key"] });
    res.statusCode = mode === "down" ? 503 : mode.startsWith("deny") ? 401 : text.includes("POISON") ? 422 : 200;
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
  const exited = new Promise((r) => child.on("exit", (code) => r(code)));
  return {
    exited,
    log: () => out,
    stop: async () => {
      const t0 = Date.now();
      child.kill("SIGTERM");
      await exited;
      return { out, ms: Date.now() - t0 };
    },
  };
}
const seqs = (mode_) => requests.filter((r) => r.mode === mode_).flatMap((r) => r.body.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l)?.seq ?? JSON.parse(l)));

// A
await send(Array.from({ length: 250 }, (_, seq) => JSON.stringify({ seq, vehicleId: `V${seq % 5}`, speed: seq % 120 })));
let c = connector({ RETRY_BACKOFF_MS: "2000" });
await sleep(6000);
const { out: logA, ms: stopA } = await c.stop();
assert.ok(requests.length > 0, "A: the connector never reached the endpoint");
assert.ok(stopA < 5000, `A: SIGTERM during retries took ${stopA} ms`);
console.log(`A ok: ${requests.length} requests, all answered 503; stopped ${stopA} ms after SIGTERM`);

// B
mode = "up";
const metricsPort = 39000 + (run % 1000);
c = connector({ HMAC_SECRET: "e2e-secret", HTTP_COMPRESS: "gzip", METRICS_PORT: String(metricsPort) });
for (let i = 0; i < 40 && new Set(seqs("up")).size < 250; i++) await sleep(250);
const health = (await fetch(`http://127.0.0.1:${metricsPort}/healthz`)).status;
const prom = await (await fetch(`http://127.0.0.1:${metricsPort}/metrics`)).text();
const { out: logB } = await c.stop();
const got = new Set(seqs("up"));
assert.equal(got.size, 250, `B: ${got.size}/250 records arrived\n${logA}\n${logB}`);
const upReqs = requests.filter((r) => r.mode === "up");
assert.ok(upReqs.every((r) => r.ua === `condense-http-sink/${version}` && r.ct === "application/x-ndjson"));
assert.ok(upReqs.every((r) => verify("e2e-secret", r.raw, r.sig, { key: r.key })), "B: a signature did not verify over the bytes sent");
assert.ok(upReqs.every((r) => new RegExp(`^${topic.replace(/\./g, "\\.")}-[01]-[0-9]+-[0-9]+$`).test(r.key)), "B: idempotency key missing");
assert.equal(health, 200);
const deliveredMetric = [...prom.matchAll(/records_delivered_total\{topic="[^"]+"\} (\d+)/g)].reduce((a, m) => a + Number(m[1]), 0);
assert.equal(deliveredMetric, 250, prom);
console.log(`B ok: 250/250 records in ${upReqs.length} gzipped, signed requests (${seqs("up").length - 250} duplicates); /healthz 200, /metrics delivered ${deliveredMetric}`);

// C
mode = "poison";
await send([...Array.from({ length: 9 }, (_, i) => JSON.stringify({ seq: 1000 + i })), "POISON"]);
c = connector({ DLQ_TOPIC: dlq });
const good = () => new Set(requests.filter((r) => r.mode === "poison" && !r.body.includes("POISON")).flatMap((r) => r.body.trim().split("\n").map((l) => JSON.parse(l).seq)));
for (let i = 0; i < 40 && good().size < 9; i++) await sleep(250);
await sleep(500);
const { out: logC } = await c.stop();
const poison = requests.filter((r) => r.mode === "poison");
assert.deepEqual([...good()].sort(), Array.from({ length: 9 }, (_, i) => 1000 + i), logC);
assert.ok(poison.every((r) => !r.body.includes('"seq":0,')), "C: records from B were resent");
assert.ok(/one by one/.test(logC) && /HTTP 422.*copied to/.test(logC), logC);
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
console.log(`C ok: the batch holding POISON was refused and resent record by record (${poison.length} requests over both partitions); 9 delivered, POISON in the DLQ with x-sink-status 422`);

// D: three good records and a poison one in the same partition and batch
mode = "stop";
await producer.send({ topic, messages: [...["G1", "G2", "G3"].map((g) => ({ key: "d", value: JSON.stringify({ seq: g }) })), { key: "d", value: "POISON" }] });
c = connector({ ON_REJECT: "stop" });
const code = await Promise.race([c.exited, sleep(15000).then(() => "timeout")]);
assert.equal(code, 1, `D: expected exit code 1, got ${code}\n${c.log()}`);
assert.ok(/ON_REJECT=stop, exiting/.test(c.log()), c.log());
const goodD = (m) => requests.filter((r) => r.mode === m && /"seq":"G[123]"/.test(r.body)).length;
assert.ok(goodD("stop") >= 3, `D: the good records were not sent before the stop\n${c.log()}`);
mode = "after-stop";
c = connector({});
// The stopped connector exited without leaving its group, so the new one waits for the session timeout (30 s) first.
for (let i = 0; i < 200 && !requests.some((r) => r.mode === "after-stop" && r.body.includes("POISON")); i++) await sleep(250);
await sleep(500);
const { out: logD } = await c.stop();
assert.ok(requests.some((r) => r.mode === "after-stop" && r.body.includes("POISON")), `D: the restart never reached the poison record\n${logD}`);
assert.equal(goodD("after-stop"), 0, `D: records delivered before ON_REJECT=stop were sent again after the restart\n${logD}`);
console.log("D ok: ON_REJECT=stop exited with code 1 after committing the three good records; the restart resent none of them");

// E: START_FROM=latest (the default) and a partition that has never had a 2xx
const topicE = `${topic}.latest`;
await admin.createTopics({ topics: [{ topic: topicE, numPartitions: 1 }], waitForLeaders: true });
const envE = { INPUT_TOPICS: topicE, KAFKA_GROUP_ID: `e2e-latest-${run}`, START_FROM: "latest" };
mode = "deny";
c = connector({ ...envE, METRICS_PORT: String(metricsPort + 1) });
for (let i = 0; i < 80; i++) {
  if (await fetch(`http://127.0.0.1:${metricsPort + 1}/healthz`).then((r) => r.status === 200, () => false)) break;
  await sleep(250);
}
await sleep(2000); // the group has joined and looked up "latest" (an empty topic: offset 0)
await producer.send({ topic: topicE, messages: Array.from({ length: 20 }, (_, i) => ({ key: "e", value: JSON.stringify({ seq: 2000 + i }) })) });
for (let i = 0; i < 40 && !requests.some((r) => r.mode === "deny"); i++) await sleep(250);
const { out: logE1 } = await c.stop();
assert.ok(requests.some((r) => r.mode === "deny"), `E: the connector never fetched the records\n${logE1}`);
mode = "allow";
c = connector(envE);
const gotE = () => new Set(requests.filter((r) => r.mode === "allow").flatMap((r) => r.body.trim().split("\n").map((l) => JSON.parse(l).seq)));
for (let i = 0; i < 60 && gotE().size < 20; i++) await sleep(250);
const { out: logE2 } = await c.stop();
assert.equal(gotE().size, 20, `E: ${gotE().size}/20 records fetched while the endpoint answered 401 arrived after the restart\n${logE1}\n${logE2}`);
console.log("E ok: START_FROM=latest, 20 records refused with 401, then all 20 delivered after a restart");

// F: while the endpoint answers 401, the records being retried are deleted (as retention would), kafkajs resets the
// position to "latest" on its own, and new records arrive; after a restart those new records must all arrive.
const topicF = `${topic}.reset`;
await admin.createTopics({ topics: [{ topic: topicF, numPartitions: 1 }], waitForLeaders: true });
const envF = { INPUT_TOPICS: topicF, KAFKA_GROUP_ID: `e2e-reset-${run}`, START_FROM: "latest" };
mode = "deny-f";
c = connector({ ...envF, METRICS_PORT: String(metricsPort + 2) });
for (let i = 0; i < 80; i++) {
  if (await fetch(`http://127.0.0.1:${metricsPort + 2}/healthz`).then((r) => r.status === 200, () => false)) break;
  await sleep(250);
}
await sleep(2000);
const sendF = (from, n) => producer.send({ topic: topicF, messages: Array.from({ length: n }, (_, i) => ({ key: "f", value: JSON.stringify({ seq: from + i }) })) });
await sendF(3000, 10);
for (let i = 0; i < 40 && !requests.some((r) => r.mode === "deny-f"); i++) await sleep(250);
await admin.fetchTopicMetadata({ topics: [topicF] }); // the admin client needs the new topic's leader
await admin.deleteTopicRecords({ topic: topicF, partitions: [{ partition: 0, offset: "10" }] });
for (let i = 0; i < 80 && !/Offset out of range/.test(c.log()); i++) await sleep(250);
assert.ok(/Offset out of range/.test(c.log()), `F: kafkajs never reset the position\n${c.log()}`);
await sleep(2000); // kafkajs has looked up "latest" again (offset 10)
await sendF(3010, 20);
const seqF = (m) => new Set(requests.filter((r) => r.mode === m).flatMap((r) => r.body.trim().split("\n").map((l) => JSON.parse(l).seq)));
for (let i = 0; i < 40 && ![...seqF("deny-f")].some((s) => s >= 3010); i++) await sleep(250);
const { out: logF1 } = await c.stop();
assert.ok([...seqF("deny-f")].some((s) => s >= 3010), `F: the records written after the reset were never fetched\n${logF1}`);
mode = "allow-f";
c = connector(envF);
for (let i = 0; i < 60 && seqF("allow-f").size < 20; i++) await sleep(250);
const { out: logF2 } = await c.stop();
const gotF = [...seqF("allow-f")].filter((s) => s >= 3010).length;
assert.equal(gotF, 20, `F: ${gotF}/20 records written after kafkajs reset the position arrived after the restart\n${logF1}\n${logF2}`);
console.log("F ok: records deleted while retrying, kafkajs reset the position, then all 20 later records delivered after a restart");

await producer.disconnect();
await admin.deleteTopics({ topics: [topic, dlq, topicE, topicF] }).catch(() => {});
await admin.disconnect();
server.close();
console.log("e2e passed");
