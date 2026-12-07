// Throughput check: KAFKA_BROKERS=127.0.0.1:9092 node bench/throughput.mjs [records] [batch sizes, comma-separated]
// Writes N telematics-sized JSON records to a fresh topic, then times the connector delivering all of them to a local
// endpoint that answers 200 at once. The number measures the connector + kafkajs, not a real endpoint.
import { spawn } from "node:child_process";
import http from "node:http";
import { Kafka, logLevel } from "kafkajs";

const brokers = process.env.KAFKA_BROKERS || "127.0.0.1:9092";
const total = Number(process.argv[2] || 50000);
const sizes = (process.argv[3] || "100,500").split(",").map(Number);
const run = Date.now();
const topic = `bench.${run}`;
const kafka = new Kafka({ clientId: "bench", brokers: brokers.split(","), logLevel: logLevel.NOTHING });

let received = 0;
let requests = 0;
const server = http.createServer((req, res) => {
  let n = 0;
  req.on("data", (c) => {
    for (const b of c) if (b === 10) n++;
  });
  req.on("end", () => {
    received += n;
    requests++;
    res.end();
  });
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));

const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ topics: [{ topic, numPartitions: 2 }], waitForLeaders: true });
const producer = kafka.producer();
await producer.connect();
const record = (i) => JSON.stringify({ vehicleId: `V${i % 50}`, timestamp: 1796643125 + i, location: { lat: 12.97 + i * 1e-6, lon: 77.59 }, speed: i % 120, rpm: 1456, fuelLevel: 52.74, engineTemp: 90, tirePressure: { frontLeft: 31.5, frontRight: 31.02, rearLeft: 34.98, rearRight: 32.91 }, ignition: "on" });
for (let i = 0; i < total; i += 1000) {
  await producer.send({ topic, messages: Array.from({ length: Math.min(1000, total - i) }, (_, j) => ({ key: `V${(i + j) % 50}`, value: record(i + j) })) });
}
await producer.disconnect();
console.log(`${total} records (${record(0).length} bytes each) in ${topic}`);

for (const size of sizes) {
  received = 0;
  requests = 0;
  const t0 = performance.now();
  const child = spawn(process.execPath, ["index.js"], {
    env: { ...process.env, KAFKA_BROKERS: brokers, INPUT_TOPICS: topic, KAFKA_GROUP_ID: `bench-${run}-${size}`, START_FROM: "earliest", HTTP_URL: `http://127.0.0.1:${server.address().port}/in`, BATCH_SIZE: String(size) },
    stdio: "ignore",
  });
  while (received < total) await new Promise((r) => setTimeout(r, 50));
  const s = (performance.now() - t0) / 1000;
  child.kill("SIGTERM");
  await new Promise((r) => child.on("exit", r));
  console.log(`BATCH_SIZE=${size}: ${total} records in ${s.toFixed(1)} s = ${Math.round(total / s)} records/s, ${requests} requests (includes start-up and group join)`);
}
await admin.deleteTopics({ topics: [topic] }).catch(() => {});
await admin.disconnect();
server.close();
