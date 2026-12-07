import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { loadConfig, ConfigError } from "../src/config.js";
import { buildRequests, deliver, sendChunk, chunks, recordBytes, DeliveryError, RejectedError } from "../src/sink.js";
import { httpPoster, retryAfterMs } from "../src/http.js";
import { sign, verify } from "../src/sign.js";
import { gunzipSync } from "node:zlib";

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
    const cfg = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${port}/in`, HTTP_HEADERS: '{"Authorization":"Bearer t0k"}' }, "9.9.9");
    const { status } = await httpPoster(cfg.http)({ body: '{"a":1}\n', contentType: "application/x-ndjson" });
    assert.equal(status, 202);
    assert.equal(seen[0].method, "POST");
    assert.equal(seen[0].body, '{"a":1}\n');
    assert.equal(seen[0].headers["user-agent"], "condense-http-sink/9.9.9");
    assert.equal(seen[0].headers.authorization, "Bearer t0k");
    assert.equal(seen[0].headers["content-type"], "application/x-ndjson");

    const before = seen.length;
    const moved = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${port}/moved` });
    assert.equal((await httpPoster(moved.http)({ body: "x", contentType: "text/plain" })).status, 302);
    assert.deepEqual(seen.slice(before).map((r) => `${r.method} ${r.url}`), ["POST /moved"]); // redirect not followed

    const slow = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${port}/slow`, HTTP_TIMEOUT_MS: "200" });
    assert.equal((await httpPoster(slow.http)({ body: "x", contentType: "text/plain" })).status, 0);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("sign/verify: covers the sent bytes and the idempotency key; refuses tampering, other keys, old or malformed headers", () => {
  const now = 1_800_000_000_000;
  const body = Buffer.from('{"a":1}\n');
  const h = sign("s3cret", body, "t-0-1-1", now);
  assert.match(h, /^t=1800000000,v1=[0-9a-f]{64}$/);
  assert.equal(verify("s3cret", body, h, { key: "t-0-1-1", now }), true);
  assert.equal(verify("s3cret", body.toString(), h, { key: "t-0-1-1", now }), true, "string body = same bytes");
  assert.equal(verify("s3cret", Buffer.from('{"a":2}\n'), h, { key: "t-0-1-1", now }), false);
  assert.equal(verify("s3cret", body, h, { key: "t-0-9-9", now }), false, "replay under a new key");
  assert.equal(verify("other", body, h, { key: "t-0-1-1", now }), false);
  assert.equal(verify("s3cret", body, h, { key: "t-0-1-1", now: now + 301_000 }), false);
  for (const bad of ["garbage", "", undefined, "t=1800000000,v1=ü", "t=x,v1=" + "a".repeat(64)]) {
    assert.equal(verify("s3cret", body, bad, { key: "t-0-1-1", now }), false, String(bad));
  }
});

test("Retry-After: seconds and HTTP dates", () => {
  assert.equal(retryAfterMs("7"), 7000);
  assert.equal(retryAfterMs(new Date(1_000_000 + 4000).toUTCString(), 1_000_000), 4000);
  assert.equal(retryAfterMs("soon"), 0);
  assert.equal(retryAfterMs(null), 0);
});

test("deliver: waits for Retry-After when it is longer than the backoff, capped by RETRY_AFTER_MAX_MS", async () => {
  const waits = [];
  const answers = [{ status: 429, retryAfterMs: 5000 }, { status: 503, retryAfterMs: 999999 }, { status: 200 }];
  await deliver(async () => answers.shift(), { messages: [1] }, sink({ retries: 5, retryBackoffMs: 100, retryAfterMaxMs: 30000 }), async (ms) => waits.push(ms), "t", 0);
  assert.deepEqual(waits, [5000, 30000]);
});

test("requests carry their source and an idempotency key; split records get their own", async () => {
  const [r] = buildRequests([msg(7, "{}"), msg(9, "{}")], "fleet", 2, sink());
  assert.equal(r.source, "fleet/2/7-9");
  assert.equal(r.key, "fleet-2-7-9");
  const keys = [];
  await sendChunk({
    messages: [msg(1, "{}"), msg(2, '"BAD"')], topic: "t", partition: 0, sink: sink(),
    post: async (req) => (keys.push(req.key), req.body.includes("BAD") ? 422 : 200), sleep: noSleep, toDlq: noSleep, log: () => {},
  });
  assert.deepEqual(keys, ["t-0-1-2", "t-0-1-1", "t-0-2-2"]);
});

test("config: signing, idempotency and compression options", () => {
  const c = loadConfig({ ...base, HMAC_SECRET: "k", HTTP_COMPRESS: "gzip", IDEMPOTENCY_HEADER: "X-Request-Id" });
  assert.equal(c.http.signatureHeader, "x-signature");
  assert.equal(c.http.idempotencyHeader, "x-request-id");
  assert.equal(c.http.compress, "gzip");
  assert.equal(loadConfig({ ...base, IDEMPOTENCY_HEADER: "none" }).http.idempotencyHeader, "");
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"Idempotency-Key":"x"}' }), /connector sets it/);
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"Content-Encoding":"br"}' }), /cannot set/);
  assert.throws(() => loadConfig({ ...base, SIGNATURE_HEADER: "bad header" }), /SIGNATURE_HEADER/);
  assert.throws(() => loadConfig({ ...base, HTTP_COMPRESS: "br" }), /HTTP_COMPRESS/);
});

test("httpPoster: gzip body, signature over the bytes sent (checkable before inflating), idempotency key, Retry-After", async () => {
  const seen = [];
  const server = http.createServer((req, res) => {
    const parts = [];
    req.on("data", (c) => parts.push(c));
    req.on("end", () => {
      seen.push({ headers: req.headers, raw: Buffer.concat(parts) });
      res.writeHead(429, { "Retry-After": "3" });
      res.end();
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  try {
    const cfg = loadConfig({ ...base, HTTP_URL: `http://127.0.0.1:${server.address().port}/in`, HMAC_SECRET: "k3y", HTTP_COMPRESS: "gzip" });
    const [req] = buildRequests([msg(5, '{"a":1}')], "t", 0, sink());
    const answer = await httpPoster(cfg.http)(req);
    assert.deepEqual([answer.status, answer.retryAfterMs, answer.attempts.length], [429, 3000, 1]);
    const got = seen[0];
    assert.equal(verify("k3y", got.raw, got.headers["x-signature"], { key: got.headers["idempotency-key"] }), true, "raw gzip bytes verify");
    assert.equal(gunzipSync(got.raw).toString(), '{"a":1}\n');
    assert.equal(got.headers["content-encoding"], "gzip");
    assert.equal(got.headers["idempotency-key"], "t-0-5-5");
    assert.equal(got.headers["x-kafka-source"], "t/0/5-5");
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("metrics: Prometheus text and health", async () => {
  const { Metrics, serveMetrics } = await import("../src/metrics.js");
  const m = new Metrics("1.0.0");
  m.request(200, 30);
  m.request(503, 2000);
  m.records("fleet", 5, 1);
  const server = await serveMetrics(0, m, "127.0.0.1");
  const base_ = `http://127.0.0.1:${server.address().port}`;
  try {
    assert.equal((await fetch(`${base_}/healthz`)).status, 503);
    m.up = true;
    assert.equal((await fetch(`${base_}/healthz`)).status, 200);
    const text = await (await fetch(`${base_}/metrics`)).text();
    for (const line of [
      'condense_http_sink_info{version="1.0.0"} 1',
      "condense_http_sink_up 1",
      'condense_http_sink_records_delivered_total{topic="fleet"} 5',
      'condense_http_sink_records_rejected_total{topic="fleet"} 1',
      'condense_http_sink_requests_total{status="503"} 1',
      'condense_http_sink_request_duration_seconds_bucket{le="0.05"} 1',
      'condense_http_sink_request_duration_seconds_bucket{le="+Inf"} 2',
      "condense_http_sink_request_duration_seconds_count 2",
    ]) assert.ok(text.includes(line), line);
  } finally {
    server.close();
  }
});

test("chunks: BATCH_MAX_BYTES closes a request before the body gets too big; an oversized record goes alone", () => {
  const m = (n) => ({ offset: "0", key: null, value: Buffer.alloc(n, 97) });
  const sizes = [...chunks([m(400), m(400), m(400), m(2000), m(10)], 100, 1000)].map((c) => c.map((x) => x.value.length));
  assert.deepEqual(sizes, [[400, 400], [400], [2000], [10]]);
  assert.equal([...chunks([m(400), m(400), m(400)], 100, 0)].length, 1);
  assert.equal(loadConfig(base).sink.batchMaxBytes, 900000);
});

test("oauth2: config is checked", () => {
  assert.equal(loadConfig(base).http.oauth2, null);
  const o = { ...base, OAUTH2_TOKEN_URL: "https://auth.example.com/token", OAUTH2_CLIENT_ID: "id", OAUTH2_CLIENT_SECRET: "s" };
  assert.equal(loadConfig(o).http.oauth2.authMethod, "basic");
  assert.throws(() => loadConfig({ ...o, OAUTH2_CLIENT_SECRET: "" }), /OAUTH2_CLIENT_SECRET/);
  assert.throws(() => loadConfig({ ...o, OAUTH2_TOKEN_URL: "ftp://x" }), /OAUTH2_TOKEN_URL/);
  assert.throws(() => loadConfig({ ...o, HTTP_HEADERS: '{"Authorization":"Bearer x"}' }), /Authorization/);
});

test("oauth2: token cached, refreshed once on 401, secrets never in the log", async () => {
  let issued = 0;
  let valid = "";
  const tokenCalls = [];
  const api = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      if (req.url === "/token") {
        tokenCalls.push({ auth: req.headers.authorization, body });
        if (process.env.__FAIL_TOKEN) return res.writeHead(401, { "content-type": "application/json" }).end('{"error":"invalid_client"}');
        valid = `tok${++issued}`;
        return res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ access_token: valid, expires_in: 3600 }));
      }
      api.push(req.headers.authorization);
      res.writeHead(req.headers.authorization === `Bearer ${valid}` ? 200 : 401).end();
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const url = `http://127.0.0.1:${server.address().port}`;
  const logs = [];
  try {
    const cfg = loadConfig({ ...base, HTTP_URL: `${url}/in`, OAUTH2_TOKEN_URL: `${url}/token`, OAUTH2_CLIENT_ID: "my id", OAUTH2_CLIENT_SECRET: "p@ss:word", OAUTH2_SCOPE: "ingest" });
    const post = httpPoster(cfg.http, globalThis.fetch, undefined, (l) => logs.push(l));
    const req = { body: "{}\n", contentType: "application/x-ndjson" };
    assert.equal((await post(req)).status, 200);
    assert.equal((await post(req)).status, 200);
    assert.equal(tokenCalls.length, 1, "token should be cached");
    assert.equal(tokenCalls[0].auth, `Basic ${Buffer.from("my%20id:p%40ss%3Aword").toString("base64")}`);
    assert.equal(tokenCalls[0].body, "grant_type=client_credentials&scope=ingest");

    valid = "rotated-on-server"; // the cached token is now refused
    assert.equal((await post(req)).status, 200);
    assert.equal(tokenCalls.length, 2, "a 401 should fetch a new token once");
    assert.deepEqual(api.slice(-2), ["Bearer tok1", "Bearer tok2"]);

    process.env.__FAIL_TOKEN = "1";
    const fresh = httpPoster(cfg.http, globalThis.fetch, undefined, (l) => logs.push(l));
    assert.equal((await fresh(req)).status, 0);
    assert.match(logs.at(-1), /token endpoint answered HTTP 401 \("invalid_client"\)/);
    assert.ok(!logs.join(" ").includes("p@ss"), "secret leaked into the log");
  } finally {
    delete process.env.__FAIL_TOKEN;
    server.closeAllConnections();
    server.close();
  }
});

test("chunks: the byte limit counts what is sent (base64 growth, JSON escaping, envelope), so bodies stay under it", () => {
  const limit = 1_048_576;
  const cases = {
    binary: Array.from({ length: 100 }, (_, i) => ({ offset: String(i), timestamp: "0", key: Buffer.from("k"), value: Buffer.alloc(8999, 0xff), headers: {} })),
    quotes: Array.from({ length: 100 }, (_, i) => ({ offset: String(i), timestamp: "0", key: null, value: Buffer.from('"'.repeat(9000)), headers: {} })),
  };
  for (const [name, messages] of Object.entries(cases)) {
    for (const [bodyFormat, payload] of [["ndjson", "value"], ["json-array", "envelope"]]) {
      const sk = sink({ bodyFormat, payload, batchMaxBytes: 900000 });
      const measure = (m) => recordBytes(m, "t", 0, sk);
      const bodies = [...chunks(messages, 100, sk.batchMaxBytes, measure)].flatMap((c) => buildRequests(c, "t", 0, sk));
      const largest = Math.max(...bodies.map((r) => Buffer.byteLength(r.body)));
      assert.ok(largest <= 900000 && largest < limit, `${name} ${bodyFormat}/${payload}: ${largest} bytes`);
      assert.equal(bodies.reduce((n, r) => n + r.messages.length, 0), 100);
    }
  }
});

test("config: HMAC_SECRET with SIGNATURE_HEADER=none is refused", () => {
  assert.throws(() => loadConfig({ ...base, HMAC_SECRET: "k", SIGNATURE_HEADER: "none" }), /SIGNATURE_HEADER is none/);
  assert.equal(loadConfig({ ...base, STARTUP_TIMEOUT_S: "0" }).sink.startupTimeoutMs, 0);
  assert.equal(loadConfig(base).sink.startupTimeoutMs, 600000);
});

test("startup: permanent Kafka errors are recognised by kafkajs type and name", async () => {
  const { permanentKafkaError } = await import("../src/startup.js");
  const { KafkaJSProtocolError, KafkaJSSASLAuthenticationError, KafkaJSConnectionError } = (await import("kafkajs")).default ?? (await import("kafkajs"));
  assert.equal(permanentKafkaError(new KafkaJSProtocolError({ type: "TOPIC_AUTHORIZATION_FAILED", code: 29, retriable: false, message: "x" })), true);
  assert.equal(permanentKafkaError(new KafkaJSProtocolError({ type: "GROUP_AUTHORIZATION_FAILED", code: 30, retriable: false, message: "x" })), true);
  assert.equal(permanentKafkaError(new KafkaJSSASLAuthenticationError("bad password")), true);
  assert.equal(permanentKafkaError(new KafkaJSProtocolError({ type: "UNKNOWN_TOPIC_OR_PARTITION", code: 3, retriable: true, message: "x" })), false);
  assert.equal(permanentKafkaError(new KafkaJSConnectionError("refused")), false);
});

test("oauth: short-lived tokens are cached, one refresh for many 401s, a caller's timeout does not fail the shared refresh", async () => {
  const { TokenSource } = await import("../src/oauth.js");
  let n = 0;
  let clock = 0;
  const slowFetch = async (_url, opts) => {
    n++;
    await new Promise((r, j) => {
      const t = setTimeout(r, 50);
      opts.signal.addEventListener("abort", () => (clearTimeout(t), j(new Error("aborted"))));
    });
    return new Response(JSON.stringify({ access_token: `tok${n}`, expires_in: 30 }), { status: 200 });
  };
  const ts = new TokenSource({ tokenUrl: "http://x/t", clientId: "a", clientSecret: "b", authMethod: "post" }, slowFetch, { timeoutMs: 5000, now: () => clock });
  assert.equal(await ts.get(), "tok1");
  clock = 10_000;
  assert.equal(await ts.get(), "tok1", "30 s token must be cached for 15 s");
  const all = await Promise.all(Array.from({ length: 10 }, () => ts.get({ failed: "tok1" })));
  assert.deepEqual(new Set(all), new Set(["tok2"]));
  assert.equal(n, 2, "ten 401s for the same token = one refresh");
  assert.equal(await ts.get({ failed: "tok1" }), "tok2", "a late 401 for the old token reuses the new one");
  assert.equal(n, 2);
});

test("metrics: an OAuth retry after 401 counts as two requests; port in use is a clear error", async () => {
  const { Metrics, serveMetrics } = await import("../src/metrics.js");
  const m = new Metrics("x");
  const a = await serveMetrics(0, m, "127.0.0.1");
  try {
    await assert.rejects(serveMetrics(a.address().port, m, "127.0.0.1"), /metrics server on 127.0.0.1:\d+: EADDRINUSE/);
  } finally {
    a.close();
  }
  let valid = "";
  let issued = 0;
  const server = http.createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      if (req.url === "/token") {
        valid = `tok${++issued}`;
        return res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ access_token: valid, expires_in: 3600 }));
      }
      res.writeHead(req.headers.authorization === `Bearer ${valid}` && issued > 1 ? 200 : 401).end();
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const url = `http://127.0.0.1:${server.address().port}`;
  try {
    const cfg = loadConfig({ ...base, HTTP_URL: `${url}/in`, OAUTH2_TOKEN_URL: `${url}/token`, OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s" });
    const answer = await httpPoster(cfg.http)({ body: "{}\n", contentType: "application/x-ndjson" });
    assert.deepEqual(answer.attempts.map((x) => x.status), [401, 200]);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("sign/verify: keys with dots cannot be shifted into the body (replay probe from the 0.4.0 review)", () => {
  const now = 1_800_000_000_000;
  const body = Buffer.from('{"speed":44.65}\n{"speed":50}\n');
  const h = sign("s", body, "orders.eu-0-5-6", now);
  assert.equal(verify("s", body, h, { key: "orders.eu-0-5-6", now }), true);
  // the 0.4.0 attack: move bytes of the body into the key
  assert.equal(verify("s", Buffer.from('65}\n{"speed":50}\n'), h, { key: 'orders.eu-0-5-6.{"speed":44', now }), false);
  // and the other way round: move the key's bytes after its first dot into the body
  assert.equal(verify("s", Buffer.from('eu-0-5-6.{"speed":44.65}\n{"speed":50}\n'), h, { key: "orders", now }), false);
  for (const t of ["²", "1e9", "-1", "1".repeat(13), " 1800000000"]) {
    assert.equal(verify("s", body, `t=${t},v1=${"a".repeat(64)}`, { key: "k", now }), false, t);
  }
});

test("metrics attempts: 401 then a network error = two requests sent; a failed token fetch = none", async () => {
  let calls = 0;
  const fakeFetch = async (url) => {
    if (String(url).endsWith("/token")) {
      return new Response(JSON.stringify({ access_token: `t${calls}`, expires_in: 3600 }), { status: 200 });
    }
    calls++;
    if (calls === 1) return new Response("", { status: 401 });
    throw new TypeError("fetch failed", { cause: { code: "ECONNRESET" } });
  };
  const cfg = loadConfig({ ...base, HTTP_URL: "http://x/in", OAUTH2_TOKEN_URL: "http://x/token", OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s" });
  const logs = [];
  const a = await httpPoster(cfg.http, fakeFetch, undefined, (l) => logs.push(l))({ body: "{}\n", contentType: "application/x-ndjson" });
  assert.equal(a.status, 0);
  assert.deepEqual(a.attempts.map((x) => x.status), [401, 0]);
  assert.match(logs[0], /got no answer \(TypeError: ECONNRESET\)/);

  const noToken = async (url) => (String(url).endsWith("/token") ? new Response("{}", { status: 500 }) : new Response("", { status: 200 }));
  const b = await httpPoster(cfg.http, noToken, undefined, () => {})({ body: "{}\n", contentType: "application/x-ndjson" });
  assert.deepEqual([b.status, b.attempts.length], [0, 0]);
});

test("startup: ILLEGAL_SASL_STATE is recoverable (kafkajs reconnects), so start-up keeps waiting", async () => {
  const { permanentKafkaError } = await import("../src/startup.js");
  const { KafkaJSProtocolError } = (await import("kafkajs")).default ?? (await import("kafkajs"));
  assert.equal(permanentKafkaError(new KafkaJSProtocolError({ type: "ILLEGAL_SASL_STATE", code: 34, retriable: false, message: "x" })), false);
});

test("waiter: no abort listener is left behind after a wait, and a stop ends a wait at once", async () => {
  const { waiter } = await import("../src/wait.js");
  const { StoppingError } = await import("../src/sink.js");
  const { getEventListeners } = await import("node:events");
  const ac = new AbortController();
  let beats = 0;
  const wait = waiter(ac.signal, async () => beats++, 2);
  for (let i = 0; i < 20; i++) await wait(5);
  assert.equal(getEventListeners(ac.signal, "abort").length, 0, "listeners piled up on the stop signal");
  assert.ok(beats >= 20);
  const t0 = Date.now();
  const long = waiter(ac.signal, async () => {}, 3000)(60000);
  setTimeout(() => ac.abort(), 20);
  await assert.rejects(long, StoppingError);
  assert.ok(Date.now() - t0 < 1000, "stop did not end the wait");
});

test("sendChunk: reports each request when it is done, in offset order, so what was delivered before a stop can be committed", async () => {
  const done = [];
  await assert.rejects(
    sendChunk({
      messages: [msg(1, '{"n":1}'), msg(2, '{"n":2}'), msg(3, "BAD"), msg(4, '{"n":4}')],
      topic: "t",
      partition: 0,
      sink: sink({ onReject: "stop" }),
      post: async (req) => (req.body.includes("BAD") ? 422 : 200),
      sleep: noSleep,
      toDlq: noSleep,
      log: () => {},
      onDone: (ms, outcome) => done.push([ms.map((m) => m.offset).join(","), outcome]),
    }),
    RejectedError,
  );
  assert.deepEqual(done, [["1", "delivered"], ["2", "delivered"]]);
  const dropped = [];
  const r = await sendChunk({
    messages: [msg(5, '{"n":5}'), msg(6, "BAD")],
    topic: "t",
    partition: 0,
    sink: sink(),
    post: async (req) => (req.body.includes("BAD") ? 422 : 200),
    sleep: noSleep,
    toDlq: noSleep,
    log: () => {},
    onDone: (ms, outcome) => dropped.push([ms.map((m) => m.offset).join(","), outcome]),
  });
  assert.deepEqual(r, { delivered: 1, rejected: 1 });
  assert.deepEqual(dropped, [["5", "delivered"], ["6", "rejected"]]);
});

test("oauth: an access token that is not a valid header value is refused without printing it", async () => {
  const f = async (url, opts) =>
    String(url).endsWith("/token")
      ? new Response(JSON.stringify({ access_token: "SECRET-TOKEN\nline2", expires_in: 3600 }), { status: 200 })
      : globalThis.fetch(url, opts);
  const cfg = loadConfig({ ...base, HTTP_URL: "http://127.0.0.1:9/in", OAUTH2_TOKEN_URL: "http://127.0.0.1:9/token", OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s" });
  const logs = [];
  const a = await httpPoster(cfg.http, f, undefined, (l) => logs.push(l))({ body: "{}\n", contentType: "application/x-ndjson" });
  assert.equal(a.status, 0);
  assert.ok(!logs.join(" ").includes("SECRET-TOKEN"), logs.join(" "));
  assert.match(logs.join(" "), /not a valid header value/);
});

test("oauth: an error text from the token endpoint cannot start a new log line", async () => {
  const f = async () => new Response(JSON.stringify({ error: "denied\n[2026-01-01T00:00:00.000Z] delivered 999999" }), { status: 400 });
  const cfg = loadConfig({ ...base, HTTP_URL: "http://127.0.0.1:9/in", OAUTH2_TOKEN_URL: "http://127.0.0.1:9/token", OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s" });
  const logs = [];
  await httpPoster(cfg.http, f, undefined, (l) => logs.push(l))({ body: "{}\n", contentType: "application/x-ndjson" });
  assert.ok(logs.length > 0 && logs.every((l) => !/[\r\n]/.test(l)), JSON.stringify(logs));
  assert.match(logs.join(" "), /token endpoint answered HTTP 400 \("denied\\n\[2026/);
});

test("config: a user agent that is not a valid header value, or a token URL with credentials, is refused at start", () => {
  assert.throws(() => loadConfig({ ...base, HTTP_USER_AGENT: "sink \u2603" }), /HTTP_USER_AGENT/);
  const o = { ...base, OAUTH2_TOKEN_URL: "https://id:pw@auth.example.com/token", OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s" };
  assert.throws(() => loadConfig(o), /OAUTH2_TOKEN_URL/);
});

test("start positions: committed on the first batch, after a jump or a gap, and after a group join; not when a batch continues", async () => {
  const { StartPositions } = await import("../src/pin.js");
  const sp = new StartPositions();
  assert.equal(sp.needsCommit("t/0", "10"), true, "first batch");
  sp.committed("t/0", "10");
  assert.equal(sp.needsCommit("t/0", "10"), false, "the same batch fetched again");
  sp.done("t/0", "19");
  assert.equal(sp.needsCommit("t/0", "20"), false, "continues");
  assert.equal(sp.needsCommit("t/0", "130"), true, "kafkajs reset the position (OFFSET_OUT_OF_RANGE)");
  assert.equal(sp.needsCommit("t/1", "0"), true, "another partition");
  sp.done("t/0", "9007199254740993");
  assert.equal(sp.needsCommit("t/0", "9007199254740994"), false, "offsets beyond 2^53");
  sp.clear();
  assert.equal(sp.needsCommit("t/0", "9007199254740994"), true, "after a group join");
});

test("config: header values with control characters are refused at start (fetch would refuse every request)", () => {
  assert.throws(() => loadConfig({ ...base, HTTP_USER_AGENT: "sink\u0001" }), /HTTP_USER_AGENT/);
  assert.throws(() => loadConfig({ ...base, HTTP_USER_AGENT: "sink\u007f" }), /HTTP_USER_AGENT/);
  assert.throws(() => loadConfig({ ...base, HTTP_HEADERS: '{"X-A":"a\\u001bb"}' }), /invalid header value/);
  assert.equal(loadConfig({ ...base, HTTP_USER_AGENT: "sink caf\u00e9\t1.0" }).http.userAgent, "sink caf\u00e9\t1.0");
  // fetch strips leading and trailing CR/LF, so such a value worked and still does
  assert.deepEqual(loadConfig({ ...base, HTTP_HEADERS: '{"X-A":"v1\\r\\n"}' }).http.headers, { "x-a": "v1\r\n" });
});

test("httpPoster: a request fetch refuses is logged without quoting the refused value", async () => {
  const f = async () => {
    throw new TypeError('Headers.append: "Bearer SECRET\\nX" is an invalid header value.');
  };
  const cfg = loadConfig({ ...base, HTTP_URL: "http://127.0.0.1:9/in" });
  const logs = [];
  const a = await httpPoster(cfg.http, f, undefined, (l) => logs.push(l))({ body: "{}\n", contentType: "application/x-ndjson" });
  assert.equal(a.status, 0);
  assert.ok(!logs.join(" ").includes("SECRET"), logs.join(" "));
  assert.match(logs[0], /fetch refused to build the request/);
});
