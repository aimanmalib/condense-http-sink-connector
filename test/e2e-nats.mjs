// End-to-end check against a real NATS server with JetStream (not part of `npm test`):
//   docker run -d --name nats-e2e -p 4222:4222 nats:2.15.3 -js --user e2e --pass e2e-pass
//   NATS_URL=nats://127.0.0.1:4222 node test/e2e-nats.mjs
// Runs the connector as a child process against a local HTTP endpoint, signed in with a user name and password:
//   A. endpoint answers 503: nothing may be acknowledged, and SIGTERM during the retries stops the connector within 5 s;
//   B. endpoint healthy: every message from A arrives, in stream order, gzipped and signed, with x-nats-source, an
//      idempotency key and the sink's own User-Agent; /metrics and /healthz report it; the consumer has nothing left;
//   C. an outage four times as long as ACK_WAIT while the connector runs: every message arrives exactly once and in
//      order, and the server redelivered none of them (the connector kept telling it they were being worked on);
//   D. one poison message answered 422 inside an ndjson batch, DLQ_ENABLED: the others arrive, the poison is stored on
//      <subject>.dlq with the Dlq-* headers and terminated, and its dead letter is not sent to the endpoint again;
//   E. ON_REJECT=stop: exit code 1 on a poison message after three good ones; started again, the three are not resent;
//   F. NATS_DELIVER_POLICY=new and a new consumer: older messages are not sent, and messages that arrive while the
//      endpoint answers 401 still arrive after a restart;
//   G. the connector is killed (SIGKILL) with messages in hand: the next start waits for the server to hand them
//      back and sends them before newer messages;
//   H. a wrong password stops the connector at once with a message that names the settings to fix;
//   I. DLQ_ENABLED where a dead letter would be lost stops the start: no stream captures <subject>.dlq, the stream
//      captures only some of the dead-letter subjects, or it is a work queue (an acknowledged message is deleted there);
//   J. the consumer is deleted while the connector runs: it exits with code 1 instead of idling behind a healthy /healthz.
import { spawn } from "node:child_process";
import http from "node:http";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { connect, usernamePasswordAuthenticator } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { verify } from "../src/sign.js";

const { version } = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const natsUrl = process.env.NATS_URL || "nats://127.0.0.1:4222";
const user = process.env.NATS_E2E_USER || "e2e";
const pass = process.env.NATS_E2E_PASS || "e2e-pass";
const run = Date.now();
const stream = `E2E_${run}`;
const root = `e2e.${run}`;

// waitOnFirstConnect: the server may still be starting (CI starts it one step earlier).
const nc = await connect({ servers: natsUrl, authenticator: usernamePasswordAuthenticator(user, pass), waitOnFirstConnect: true });
const jsm = await jetstreamManager(nc);
const js = jetstream(nc);
await jsm.streams.add({ name: stream, subjects: [`${root}.>`] });
const publish = async (subject, values) => {
  for (const v of values) await js.publish(`${root}.${subject}`, v);
};
const consumerInfo = (name) => jsm.consumers.info(stream, name);

let mode = "down";
const requests = [];
const server = http.createServer((req, res) => {
  const body = [];
  req.on("data", (c) => body.push(c));
  req.on("end", async () => {
    const raw = Buffer.concat(body);
    const text = req.headers["content-encoding"] === "gzip" ? gunzipSync(raw).toString() : raw.toString();
    const status = mode === "down" ? 503 : mode.startsWith("deny") ? 401 : text.includes("POISON") ? 422 : 200;
    requests.push({ mode, status, ua: req.headers["user-agent"], ct: req.headers["content-type"], body: text, raw, sig: req.headers["x-signature"], key: req.headers["idempotency-key"], source: req.headers["x-nats-source"] });
    if (mode === "slow") await sleep(60000);
    res.statusCode = status;
    res.end();
  });
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const url = `http://127.0.0.1:${server.address().port}/ingest`;

function connector(extra) {
  const child = spawn(process.execPath, ["index.js"], {
    env: {
      PATH: process.env.PATH,
      NATS_URL: natsUrl,
      NATS_AUTH_MECHANISM: "USERNAME_PASSWORD",
      NATS_USERNAME: user,
      NATS_PASSWORD: pass,
      STREAM_NAME: stream,
      HTTP_URL: url,
      RETRIES: "2",
      RETRY_BACKOFF_MS: "50",
      BATCH_SIZE: "40",
      ...extra,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let out = "";
  child.stdout.on("data", (d) => (out += d));
  child.stderr.on("data", (d) => (out += d));
  const exited = new Promise((r) => child.on("exit", (code, signal) => r(code ?? signal)));
  return {
    exited,
    log: () => out,
    kill: () => (child.kill("SIGKILL"), exited),
    stop: async () => {
      const t0 = Date.now();
      child.kill("SIGTERM");
      await exited;
      return { out, ms: Date.now() - t0 };
    },
  };
}
// Lines of the requests sent in a mode: by default only of those the endpoint accepted.
const lines = (mode_, accepted = true) => requests.filter((r) => r.mode === mode_ && r.body && (!accepted || r.status === 200)).flatMap((r) => r.body.trim().split("\n").filter(Boolean));
const seqs = (mode_) => lines(mode_).filter((l) => l.startsWith("{")).map((l) => JSON.parse(l).seq);
const ascending = (list) => list.every((v, i) => i === 0 || v > list[i - 1]);
async function until(what, fn, ms = 30000) {
  const t0 = Date.now();
  for (;;) {
    if (await fn()) return;
    if (Date.now() - t0 > ms) assert.fail(`timed out waiting for ${what}`);
    await sleep(100);
  }
}
const records = (from, n) => Array.from({ length: n }, (_, i) => JSON.stringify({ seq: from + i, vehicleId: `V${(from + i) % 5}`, speed: (from + i) % 120 }));

// A
const envAB = { STREAM_SUBJECTS: `${root}.ab.>`, CONSUMER_NAME: "ab" };
await publish("ab.v1", records(0, 250));
let c = connector({ ...envAB, RETRY_BACKOFF_MS: "2000" });
await sleep(6000);
const { out: logA, ms: stopA } = await c.stop();
assert.ok(requests.length > 0, `A: the connector sent nothing:\n${logA}`);
assert.ok(requests.every((r) => r.mode === "down"));
assert.ok(stopA < 5000, `A: SIGTERM took ${stopA} ms during retries`);
let info = await consumerInfo("ab");
assert.equal(info.ack_floor.stream_seq, 0, "A: a message was acknowledged while the endpoint answered 503");
assert.equal(info.num_pending + info.num_ack_pending, 250, "A: not all 250 messages are still owed");
console.log(`A ok: ${requests.length} failed attempt(s), nothing acknowledged, stopped in ${stopA} ms`);

// B
mode = "up";
const metricsPort = 39000 + (run % 1000);
c = connector({ ...envAB, HMAC_SECRET: "e2e-secret", HTTP_COMPRESS: "gzip", METRICS_PORT: String(metricsPort) });
await until("B: 250 records", () => seqs("up").length >= 250);
await sleep(500);
const health = (await fetch(`http://127.0.0.1:${metricsPort}/healthz`)).status;
const prom = await (await fetch(`http://127.0.0.1:${metricsPort}/metrics`)).text();
await c.stop();
const upReqs = requests.filter((r) => r.mode === "up" && r.status === 200);
assert.deepEqual(seqs("up"), Array.from({ length: 250 }, (_, i) => i), "B: not exactly the 250 records, once each, in stream order");
assert.ok(upReqs.every((r) => r.ua === `condense-http-sink/${version}`), "B: User-Agent is not the sink's own");
assert.ok(upReqs.every((r) => r.ct === "application/x-ndjson"));
assert.ok(upReqs.every((r) => verify("e2e-secret", r.raw, r.sig, { key: r.key })), "B: a signature did not verify over the bytes sent");
assert.ok(upReqs.every((r) => new RegExp(`^${stream}/\\d+-\\d+$`).test(r.source)), `B: x-nats-source is not stream/first-last: ${upReqs[0].source}`);
assert.ok(upReqs.every((r) => r.key === r.source.replace("/", "-")), "B: the idempotency key is not derived from the source");
assert.equal(health, 200);
const deliveredMetric = Number(/condense_http_sink_records_delivered_total\{topic="[^"]+"\} (\d+)/.exec(prom)?.[1]);
assert.equal(deliveredMetric, 250, "B: /metrics does not count 250 delivered records");
info = await consumerInfo("ab");
assert.deepEqual([info.num_pending, info.num_ack_pending, info.ack_floor.stream_seq], [0, 0, 250], "B: the consumer still owes messages");
console.log(`B ok: 250/250 records in order in ${upReqs.length} gzipped, signed requests; /healthz 200, /metrics delivered ${deliveredMetric}; consumer has nothing left`);

// C
const envC = { STREAM_SUBJECTS: `${root}.c.>`, CONSUMER_NAME: "c", ACK_WAIT: "2s", RETRY_BACKOFF_MS: "300" };
mode = "down";
c = connector(envC);
await publish("c.v1", records(1000, 120));
await sleep(8000); // four times ACK_WAIT
const during = await consumerInfo("c");
assert.equal(during.num_ack_pending, 120, "C: the 120 messages are not all in hand during the outage");
assert.equal(during.num_redelivered, 0, "C: the server redelivered messages during the outage (no in-progress signal)");
mode = "upC";
await until("C: 120 records", () => seqs("upC").length >= 120);
await publish("c.v1", records(1120, 30));
await until("C: 150 records", () => seqs("upC").length >= 150);
await sleep(2500); // longer than ACK_WAIT: a message acknowledged too late would come again now
await c.stop();
assert.deepEqual(seqs("upC"), Array.from({ length: 150 }, (_, i) => 1000 + i), "C: not exactly the 150 records, once each, in stream order");
info = await consumerInfo("c");
assert.deepEqual([info.num_pending, info.num_ack_pending], [0, 0]);
console.log(`C ok: 150/150 records once each and in order after an 8 s outage with ACK_WAIT=2s; the server redelivered none`);

// D
const envD = { STREAM_SUBJECTS: `${root}.d.>`, CONSUMER_NAME: "d", DLQ_ENABLED: "true", BATCH_MAX_WAIT: "1s" };
mode = "upD";
const before = (await jsm.streams.info(stream)).state.messages;
c = connector(envD);
await until("D: connector ready", () => /sending/.test(c.log()));
await publish("d.v1", [...records(2000, 5), "POISON", ...records(2005, 5)]);
await until("D: 10 good records", () => seqs("upD").length >= 10);
await until("D: the dead letter is stored", async () => (await jsm.streams.info(stream)).state.messages === before + 12);
await sleep(3000); // time for a dead-letter loop to show
await c.stop();
assert.deepEqual(seqs("upD").sort((a, b) => a - b), Array.from({ length: 10 }, (_, i) => 2000 + i), "D: the good records did not all arrive exactly once");
assert.equal((await jsm.streams.info(stream)).state.messages, before + 12, "D: more than one dead letter was written (a loop)");
const dead = await jsm.streams.getMessage(stream, { last_by_subj: `${root}.d.v1.dlq` });
assert.equal(new TextDecoder().decode(dead.data), "POISON");
assert.equal(dead.header.get("Dlq-Original-Subject"), `${root}.d.v1`);
assert.equal(dead.header.get("Dlq-Original-Stream"), stream);
assert.equal(dead.header.get("Dlq-Original-Consumer"), "d");
assert.match(dead.header.get("Dlq-Original-Stream-Sequence"), /^\d+$/);
assert.equal(dead.header.get("Dlq-Failure-Reason"), "endpoint refused the record with HTTP 422");
const poisonTries = lines("upD", false).filter((l) => l.includes("POISON")).length;
assert.equal(poisonTries, 2, `D: the poison record went to the endpoint ${poisonTries} times (expected: once in its batch, once alone)`);
info = await consumerInfo("d");
assert.deepEqual([info.num_pending, info.num_ack_pending], [0, 0], "D: the consumer still owes messages");
console.log(`D ok: 10/10 good records, the poison stored on ${root}.d.v1.dlq with its Dlq-* headers and terminated; its dead letter was not sent again`);

// E
const envE = { STREAM_SUBJECTS: `${root}.e.>`, CONSUMER_NAME: "e", ON_REJECT: "stop", BODY_FORMAT: "single" };
mode = "upE";
await publish("e.v1", [...records(3000, 3), "POISON", ...records(3003, 2)]);
c = connector(envE);
assert.equal(await c.exited, 1, `E: exit code is not 1:\n${c.log()}`);
assert.deepEqual(seqs("upE"), [3000, 3001, 3002]);
mode = "upE2";
c = connector(envE);
assert.equal(await c.exited, 1, "E: the second start did not stop on the poison record again");
assert.deepEqual(seqs("upE2"), [], "E: records delivered before the stop were sent again");
console.log("E ok: ON_REJECT=stop exits 1 on the poison record; the three records before it are not sent again");

// F
const envF = { STREAM_SUBJECTS: `${root}.f.>`, CONSUMER_NAME: "f", NATS_DELIVER_POLICY: "new", METRICS_PORT: String(metricsPort + 1) };
await publish("f.v1", records(4000, 5)); // before the consumer exists: must not be sent
mode = "denyF";
c = connector(envF);
await until("F: connector up", () => fetch(`http://127.0.0.1:${metricsPort + 1}/healthz`).then((r) => r.status === 200, () => false));
await publish("f.v1", records(4100, 20));
await until("F: an attempt", () => requests.some((r) => r.mode === "denyF"));
await c.stop();
mode = "upF";
c = connector(envF);
await until("F: 20 records", () => seqs("upF").length >= 20);
await sleep(500);
await c.stop();
assert.deepEqual(seqs("upF"), Array.from({ length: 20 }, (_, i) => 4100 + i), "F: not exactly the 20 records published after the consumer was created");
console.log("F ok: NATS_DELIVER_POLICY=new skips what was there before; 20/20 records fetched during 401 arrive after the restart");

// G
const envG = { STREAM_SUBJECTS: `${root}.g.>`, CONSUMER_NAME: "g", ACK_WAIT: "2s", HTTP_TIMEOUT_MS: "120000" };
mode = "slow";
await publish("g.v1", records(5000, 30));
c = connector(envG);
await until("G: a request in flight", () => requests.some((r) => r.mode === "slow"));
await c.kill();
await publish("g.v1", records(5030, 10)); // newer messages, never handed to the killed run
mode = "upG";
c = connector(envG);
await until("G: 40 records", () => seqs("upG").length >= 40, 40000);
await sleep(500);
await c.stop();
assert.deepEqual(seqs("upG"), Array.from({ length: 40 }, (_, i) => 5000 + i), "G: not every record once, the killed run's 30 before the 10 newer ones");
console.log("G ok: after a SIGKILL with 30 messages in hand, the restart sends those 30 first, then 10 newer ones: 40/40 in stream order");

// H
c = connector({ STREAM_SUBJECTS: `${root}.ab.>`, CONSUMER_NAME: "h", NATS_PASSWORD: "wrong" });
const codeH = await Promise.race([c.exited, sleep(15000).then(() => "still running")]);
if (codeH === "still running") await c.stop();
assert.equal(codeH, 1, `H: a wrong password did not stop the connector:\n${c.log()}`);
assert.match(c.log(), /fix NATS_AUTH_MECHANISM, its credentials or the user's permissions/, "H: the log does not name the settings to fix");
assert.ok(!c.log().includes("wrong"), "H: the password is in the log");
console.log("H ok: a wrong password stops the connector with exit code 1 and a message naming the settings to fix");

// I
await jsm.streams.add({ name: `${stream}_ONE`, subjects: [`one.${run}.a`] });
await jsm.streams.add({ name: `${stream}_SOME`, subjects: [`some.${run}.*`, `some.${run}.x.dlq`] });
await jsm.streams.add({ name: `${stream}_WQ`, subjects: [`wq.${run}.>`], retention: "workqueue" });
c = connector({ STREAM_NAME: `${stream}_ONE`, STREAM_SUBJECTS: `one.${run}.a`, CONSUMER_NAME: "i1", DLQ_ENABLED: "true" });
let codeI = await Promise.race([c.exited, sleep(15000).then(() => "still running")]);
if (codeI === "still running") await c.stop();
assert.equal(codeI, 1, `I: DLQ_ENABLED started although no stream captures the dead-letter subject:\n${c.log()}`);
assert.match(c.log(), new RegExp(`no stream captures one\\.${run}\\.a\\.dlq`));
c = connector({ STREAM_NAME: `${stream}_SOME`, STREAM_SUBJECTS: `some.${run}.*`, CONSUMER_NAME: "i3", DLQ_ENABLED: "true" });
codeI = await Promise.race([c.exited, sleep(15000).then(() => "still running")]);
if (codeI === "still running") await c.stop();
assert.equal(codeI, 1, `I: DLQ_ENABLED started although the stream captures only one dead-letter subject:\n${c.log()}`);
assert.match(c.log(), /does not capture every dead letter of some\.\d+\.\*/);
c = connector({ STREAM_NAME: `${stream}_WQ`, STREAM_SUBJECTS: `wq.${run}.>`, CONSUMER_NAME: "i2", DLQ_ENABLED: "true" });
codeI = await Promise.race([c.exited, sleep(15000).then(() => "still running")]);
if (codeI === "still running") await c.stop();
assert.equal(codeI, 1, `I: DLQ_ENABLED started on a work-queue stream:\n${c.log()}`);
assert.match(c.log(), /has workqueue retention, which deletes them/);
await assert.rejects(jsm.consumers.info(`${stream}_WQ`, "i2"), /not found/, "I: a consumer was created before the refusal");
console.log("I ok: DLQ_ENABLED refuses to start when no stream captures <subject>.dlq, when it captures only some, and on a work-queue stream");

// J
mode = "upJ";
c = connector({ STREAM_SUBJECTS: `${root}.j.>`, CONSUMER_NAME: "j", METRICS_PORT: String(metricsPort + 2) });
await until("J: connector up", () => fetch(`http://127.0.0.1:${metricsPort + 2}/healthz`).then((r) => r.status === 200, () => false));
await publish("j.v1", records(6000, 3));
await until("J: 3 records", () => seqs("upJ").length >= 3);
await jsm.consumers.delete(stream, "j");
const codeJ = await Promise.race([c.exited, sleep(60000).then(() => "still running")]);
if (codeJ === "still running") await c.stop();
assert.equal(codeJ, 1, `J: the connector kept running after its consumer was deleted:\n${c.log().slice(-600)}`);
assert.match(c.log(), /fatal: .*consumer/i, `J: the exit does not name the consumer:\n${c.log().slice(-600)}`);
console.log("J ok: 3/3 records, then the consumer is deleted and the connector exits with code 1");

for (const name of [stream, `${stream}_ONE`, `${stream}_SOME`, `${stream}_WQ`]) await jsm.streams.delete(name);
await nc.close();
server.closeAllConnections();
server.close();
console.log("e2e-nats ok");
