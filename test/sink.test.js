import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { loadConfig, ConfigError } from "../src/config.js";
import { buildRequests, deliver, sendChunk, chunks, DeliveryError, RejectedError } from "../src/sink.js";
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

test("sign/verify: the reference verifier accepts our signature and refuses tampering, other secrets and old timestamps", () => {
  const now = 1_800_000_000_000;
  const h = sign("s3cret", '{"a":1}\n', now);
  assert.match(h, /^t=1800000000,v1=[0-9a-f]{64}$/);
  assert.equal(verify("s3cret", '{"a":1}\n', h, { now }), true);
  assert.equal(verify("s3cret", '{"a":2}\n', h, { now }), false);
  assert.equal(verify("other", '{"a":1}\n', h, { now }), false);
  assert.equal(verify("s3cret", '{"a":1}\n', h, { now: now + 301_000 }), false);
  assert.equal(verify("s3cret", '{"a":1}\n', "garbage", { now }), false);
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

test("httpPoster: gzip body, signature over the uncompressed body, idempotency key, Retry-After read", async () => {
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
    assert.deepEqual([answer.status, answer.retryAfterMs], [429, 3000]);
    const got = seen[0];
    const body = gunzipSync(got.raw).toString();
    assert.equal(body, '{"a":1}\n');
    assert.equal(got.headers["content-encoding"], "gzip");
    assert.equal(got.headers["idempotency-key"], "t-0-5-5");
    assert.equal(got.headers["x-kafka-source"], "t/0/5-5");
    assert.equal(verify("k3y", body, got.headers["x-signature"]), true);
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
    assert.match(logs.at(-1), /token endpoint answered HTTP 401 \(invalid_client\)/);
    assert.ok(!logs.join(" ").includes("p@ss"), "secret leaked into the log");
  } finally {
    delete process.env.__FAIL_TOKEN;
    server.closeAllConnections();
    server.close();
  }
});
