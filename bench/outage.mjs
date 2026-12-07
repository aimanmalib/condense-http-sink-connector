// Outage drill: KAFKA_BROKERS=127.0.0.1:9092 node bench/outage.mjs [out.csv]
// A producer writes 100 records/s for 60 s. The endpoint answers 503 from second 15 to second 35, then 200 again.
// Every 0.5 s the script samples how many records were written and how many distinct records the endpoint accepted,
// and writes them as CSV (t_s, written, accepted, endpoint_up). The README chart is drawn from this file.
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import http from "node:http";
import { Kafka, logLevel } from "kafkajs";

const brokers = process.env.KAFKA_BROKERS || "127.0.0.1:9092";
const out = process.argv[2] || "outage.csv";
const run = Date.now();
const topic = `outage.${run}`;
const kafka = new Kafka({ clientId: "outage", brokers: brokers.split(","), logLevel: logLevel.NOTHING });
const DOWN = [15, 35];
const RATE = 100;
const SECONDS = 60;

let up = true;
const accepted = new Set();
const server = http.createServer((req, res) => {
  let body = "";
  req.on("data", (c) => (body += c));
  req.on("end", () => {
    if (!up) return res.writeHead(503).end();
    for (const line of body.trim().split("\n")) accepted.add(JSON.parse(line).seq);
    res.writeHead(200).end();
  });
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));

const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ topics: [{ topic, numPartitions: 2 }], waitForLeaders: true });
const producer = kafka.producer();
await producer.connect();

const child = spawn(process.execPath, ["index.js"], {
  env: { ...process.env, KAFKA_BROKERS: brokers, INPUT_TOPICS: topic, KAFKA_GROUP_ID: `outage-${run}`, START_FROM: "earliest", HTTP_URL: `http://127.0.0.1:${server.address().port}/in`, RETRY_BACKOFF_MS: "500", BATCH_SIZE: "100" },
  stdio: "ignore",
});
await new Promise((r) => setTimeout(r, 3000)); // let the consumer join before the clock starts

let written = 0;
const rows = ["t_s,written,accepted,endpoint_up"];
const t0 = Date.now();
const writer = setInterval(async () => {
  if ((Date.now() - t0) / 1000 >= SECONDS) return;
  const batch = Array.from({ length: RATE / 10 }, () => ({ key: `V${written % 5}`, value: JSON.stringify({ seq: written++ }) }));
  await producer.send({ topic, messages: batch });
}, 100);
for (let tick = 0; tick <= (SECONDS + 15) * 2; tick++) {
  const t = (Date.now() - t0) / 1000;
  up = !(t >= DOWN[0] && t < DOWN[1]);
  rows.push(`${t.toFixed(1)},${written},${accepted.size},${up ? 1 : 0}`);
  if (t > SECONDS && accepted.size === written) break;
  await new Promise((r) => setTimeout(r, 500));
}
clearInterval(writer);
child.kill("SIGTERM");
await new Promise((r) => child.on("exit", r));
writeFileSync(out, rows.join("\n") + "\n");
const last = rows.at(-1).split(",");
console.log(`written ${last[1]}, accepted ${last[2]} distinct, last sample at ${last[0]} s -> ${out}`);
await producer.disconnect();
await admin.deleteTopics({ topics: [topic] }).catch(() => {});
await admin.disconnect();
server.close();
