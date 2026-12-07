import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { loadConfig, ConfigError } from "../src/config.js";
import { buildRequests, deliver, sendChunk, chunks, DeliveryError, RejectedError } from "../src/sink.js";
import { httpPoster } from "../src/http.js";

const base = { KAFKA_BROKERS: "b1:9092, b2:9092", INPUT_TOPICS: "a,b", HTTP_URL: "https://example.com/ingest/secret-token?k=v" };
const msg = (offset, value, key = "k1") => ({ offset: String(offset), timestamp: "1700000000000", key: Buffer.from(key), value: Buffer.from(value), headers: { h: Buffer.from("x") } });
const noSleep = async () => {};
const sink = (over = {}) => ({ ...loadConfig(base).sink, ...over });

test("config: defaults, lists and secrets kept out of the log URL", () => {
  const c = loadConfig(base, "1.2.3");
  assert.deepEqual(c.kafka.brokers, ["b1:9092", "b2:9092"]);
  assert.deepEqual(c.kafka.topics, ["a", "b"]);
  assert.equal(c.http.safeUrl, "https://example.com");
  assert.equal(c.http.userAgent, "condense-http-sink/1.2.3");
  assert.equal(c.sink.bodyFormat, "ndjson");
  assert.equal(c.kafka.fromBeginning, false);
});

test("config: rejects missing and malformed values", () => {
  assert.throws(() => loadConfig({}), /KAFKA_BROKERS, INPUT_TOPICS, HTTP_URL/);
  assert.throws(() => loadConfig({ ...base, HTTP_URL: "ftp://x" }), ConfigError);
  assert.throws(() => loadConfig({ ...base, BATCH_SIZE: "0" }), /BATCH_SIZE/);
  assert.throws(() => loadConfig({ ...base, BODY_FORMAT: "xml" }), /BODY_FORMAT/);
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: "Bearer x" }), /JSON object/);
  assert.throws(() => loadConfig({ ...base, KAFKA_USERNAME: "u" }), /both/);
  assert.throws(() => loadConfig({ ...base, START_FROM: "earlist" }), /START_FROM/);
});

test("ndjson: one line per message, strings quoted so newlines cannot split a record", () => {
  const [r] = buildRequests([msg(1, '{"a":1}'), msg(2, "plain\ntext")], "t", 0, sink());
  assert.equal(r.contentType, "application/x-ndjson");
  assert.equal(r.body, '{"a":1}\n"plain\\ntext"\n');
  assert.equal(r.messages.length, 2);
});

test("values pass through as written: big integers, trailing zeros, pretty-printed JSON", () => {
  const big = '{"id":12345678901234567890,"fuel":1.10}';
  const pretty = '{\n  "a": 1\n}';
  const [r] = buildRequests([msg(1, big), msg(2, pretty)], "t", 0, sink());
  assert.equal(r.body, `${big}\n{   "a": 1 }\n`);
  const [e] = buildRequests([msg(1, big)], "t", 0, sink({ bodyFormat: "json-array", payload: "envelope" }));
  assert.ok(e.body.endsWith(`"value":${big}}]`), e.body);
  const [s1] = buildRequests([msg(1, big)], "t", 0, sink({ bodyFormat: "single" }));
  assert.equal(s1.body, big);
});

test("a null value (tombstone) is sent as null", () => {
  const [r] = buildRequests([{ offset: "1", timestamp: "0", key: null, value: null, headers: {} }], "t", 0, sink({ bodyFormat: "json-array", payload: "envelope" }));
  assert.deepEqual(JSON.parse(r.body)[0].value, null);
  assert.equal(JSON.parse(r.body)[0].key, null);
});

test("json-array and envelope payload", () => {
  const [r] = buildRequests([msg(7, '{"a":1}')], "fleet", 3, sink({ bodyFormat: "json-array", payload: "envelope" }));
  assert.deepEqual(JSON.parse(r.body), [
    { topic: "fleet", partition: 3, offset: "7", timestamp: "1700000000000", key: "k1", headers: { h: "x" }, value: { a: 1 } },
  ]);
});

test("single: one request per message, raw text stays text", () => {
  const rs = buildRequests([msg(1, '{"a":1}'), msg(2, "hello")], "t", 0, sink({ bodyFormat: "single" }));
  assert.equal(rs.length, 2);
  assert.deepEqual([rs[0].contentType, rs[0].body], ["application/json", '{"a":1}']);
  assert.deepEqual([rs[1].contentType, rs[1].body], ["text/plain; charset=utf-8", "hello"]);
});

test("deliver: retries 5xx, 429 and network errors with backoff, then succeeds", async () => {
  const statuses = [0, 503, 429, 200];
  const waits = [];
  const status = await deliver(async () => statuses.shift(), { messages: [1] }, sink({ retries: 5, retryBackoffMs: 100 }), async (ms) => waits.push(ms), "t", 0);
  assert.equal(status, 200);
  assert.deepEqual(waits, [100, 200, 400]);
});

test("deliver: gives up with DeliveryError so the offset is not committed", async () => {
  await assert.rejects(deliver(async () => 502, { messages: [1] }, sink({ retries: 3, retryBackoffMs: 0 }), noSleep, "t", 0), DeliveryError);
});

test("deliver: 400 and 422 mean bad records and are not retried", async () => {
  for (const code of [400, 422]) {
    let calls = 0;
    await assert.rejects(
      deliver(async () => (calls++, code), { messages: [1] }, sink({ retries: 5, retryBackoffMs: 0 }), noSleep, "t", 0),
      (e) => e instanceof RejectedError && e.status === code,
    );
    assert.equal(calls, 1);
  }
});

test("deliver: a broken endpoint (3xx, 401, 403, 404, 413) is retried, never treated as bad records", async () => {
  for (const code of [302, 401, 403, 404, 413]) {
    let calls = 0;
    await assert.rejects(deliver(async () => (calls++, code), { messages: [1] }, sink({ retries: 3, retryBackoffMs: 0 }), noSleep, "t", 0), DeliveryError);
    assert.equal(calls, 3, `HTTP ${code}`);
  }
});

test("deliver: sends a heartbeat after every attempt", async () => {
  let beats = 0;
  const answers = [503, 503, 200];
  await deliver(async () => answers.shift(), { messages: [1] }, sink({ retries: 5, retryBackoffMs: 0 }), noSleep, "t", 0, async () => beats++);
  assert.equal(beats, 3);
});

test("sendChunk: a rejected batch is resent record by record, so only the bad record is dropped", async () => {
  const dlq = [];
  const bodies = [];
  const r = await sendChunk({
    messages: [msg(1, '{"n":1}'), msg(2, "BAD"), msg(3, '{"n":3}')],
    topic: "t",
    partition: 0,
    sink: sink({ dlqTopic: "t.dlq" }),
    post: async (req) => (bodies.push(req.body), req.body.includes("BAD") ? 422 : 200),
    sleep: noSleep,
    toDlq: async (ms, status) => dlq.push([ms.map((m) => m.offset), status]),
    log: () => {},
  });
  assert.deepEqual(r, { delivered: 2, rejected: 1 });
  assert.deepEqual(dlq, [[["2"], 422]]);
  assert.deepEqual(bodies, ['{"n":1}\n"BAD"\n{"n":3}\n', '{"n":1}\n', '"BAD"\n', '{"n":3}\n']);
});

test("binary values and keys are sent as base64, repeated headers stay arrays", () => {
  const bin = Buffer.from([0xff, 0x00, 0xfe]);
  const [r] = buildRequests([{ offset: "1", timestamp: "0", key: bin, value: bin, headers: { h: [Buffer.from("a"), Buffer.from("b")] } }], "t", 0, sink({ bodyFormat: "json-array", payload: "envelope" }));
  const e = JSON.parse(r.body)[0];
  assert.equal(e.value, bin.toString("base64"));
  assert.equal(e.value_encoding, "base64");
  assert.equal(e.key, bin.toString("base64"));
  assert.equal(e.key_encoding, "base64");
  assert.deepEqual(e.headers.h, ["a", "b"]);
});

test("config: headers are checked and normalised", () => {
  assert.deepEqual(loadConfig({ ...base, HTTP_HEADERS: '{"X-Api-Key":"k"}' }).http.headers, { "x-api-key": "k" });
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"content-type":"text/plain"}' }), /cannot set/);
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"User-Agent":"me"}' }), /HTTP_USER_AGENT/);
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"X-A":"1","x-a":"2"}' }), /twice/);
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"X-A":"line\\nbreak"}' }), /invalid header/);
  assert.throws(() => loadConfig({ ...base, HTTP_URL: "https://u:p@example.com/x" }), /user name or password/);
  assert.throws(() => loadConfig({ ...base, KAFKA_SSL: "yes" }), /KAFKA_SSL/);
  assert.deepEqual(loadConfig({ ...base, REJECT_STATUSES: "400, 409, 422" }).sink.rejectStatuses, [400, 409, 422]);
  assert.throws(() => loadConfig({ ...base, REJECT_STATUSES: "429" }), /REJECT_STATUSES/);
  assert.throws(() => loadConfig({ ...base, REJECT_STATUSES: "500" }), /REJECT_STATUSES/);
});

test("sendChunk: ON_REJECT=drop keeps going and copies the rejected messages to the DLQ", async () => {
  const dlq = [];
  const logs = [];
  const answers = [200, 422, 200];
  const r = await sendChunk({
    messages: [msg(1, "{}"), msg(2, "{}"), msg(3, "{}")],
    topic: "t",
    partition: 0,
    sink: sink({ bodyFormat: "single", dlqTopic: "t.dlq" }),
    post: async () => answers.shift(),
    sleep: noSleep,
    toDlq: async (ms, status) => dlq.push([ms.map((m) => m.offset), status]),
    log: (l) => logs.push(l),
  });
  assert.deepEqual(r, { delivered: 2, rejected: 1 });
  assert.deepEqual(dlq, [[["2"], 422]]);
  assert.match(logs[0], /HTTP 422.*copied to t\.dlq/);
});

test("sendChunk: ON_REJECT=stop rethrows", async () => {
  await assert.rejects(
    sendChunk({ messages: [msg(1, "{}")], topic: "t", partition: 0, sink: sink({ onReject: "stop" }), post: async () => 422, sleep: noSleep, toDlq: noSleep, log: () => {} }),
    RejectedError,
  );
});

test("chunks splits by batch size", () => {
  assert.deepEqual([...chunks([1, 2, 3, 4, 5], 2)], [[1, 2], [3, 4], [5]]);
});

test("httpPoster: real request carries body, headers and a named User-Agent; timeout = 0", async () => {
  const seen = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      seen.push({ method: req.method, url: req.url, headers: req.headers, body });
      if (req.url.includes("slow")) return setTimeout(() => res.end(), 1000);
      if (req.url.includes("moved")) {
        res.writeHead(302, { Location: "/in" });
        return res.end();
      }
      res.statusCode = 202;
      res.end("ok");
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address();
  try {
    const cfg = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${port}/in`, HTTP_HEADERS: '{"Authorization":"Bearer t0k"}', HTTP_TIMEOUT_MS: "200" }, "9.9.9");
    const status = await httpPoster(cfg.http)({ body: '{"a":1}\n', contentType: "application/x-ndjson" });
    assert.equal(status, 202);
    assert.equal(seen[0].method, "POST");
    assert.equal(seen[0].body, '{"a":1}\n');
    assert.equal(seen[0].headers["user-agent"], "condense-http-sink/9.9.9");
    assert.equal(seen[0].headers.authorization, "Bearer t0k");
    assert.equal(seen[0].headers["content-type"], "application/x-ndjson");

    const before = seen.length;
    const moved = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${port}/moved` });
    assert.equal(await httpPoster(moved.http)({ body: "x", contentType: "text/plain" }), 302);
    assert.deepEqual(seen.slice(before).map((r) => `${r.method} ${r.url}`), ["POST /moved"]); // redirect not followed

    const slow = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${port}/slow`, HTTP_TIMEOUT_MS: "200" });
    assert.equal(await httpPoster(slow.http)({ body: "x", contentType: "text/plain" }), 0);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});
