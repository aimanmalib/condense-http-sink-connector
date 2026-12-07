// The NATS JetStream source without a server: subject matching, the message shape, dead-letter headers, the inbox that
// holds undelivered messages, and the settings. test/e2e-nats.mjs runs the whole connector against a real server.
import { test } from "node:test";
import assert from "node:assert/strict";
import { covers, toMessage, dlqHeaders, natsOrigin, Inbox, connectOptions, sampleSubject, deadLetterPattern } from "../src/nats.js";
import { buildRequests, sendChunk } from "../src/sink.js";
import { loadConfig, ConfigError } from "../src/config.js";

const base = { NATS_URL: "nats://127.0.0.1:4222", STREAM_NAME: "TELEMETRY", STREAM_SUBJECTS: "telemetry.>", CONSUMER_NAME: "http-sink", HTTP_URL: "https://example.com/in" };
const sinkCfg = (extra = {}) => loadConfig({ ...base, ...extra }).sink;

// A JetStream message as @nats-io/jetstream hands it over, recording what the connector tells the server about it.
function jsMsg(seq, data, { subject = "telemetry.v1", headers = null, deliveryCount = 1 } = {}) {
  const calls = [];
  return {
    seq,
    subject,
    data: new TextEncoder().encode(data),
    headers,
    timestampNanos: 1765144000123456789n,
    info: { deliveryCount },
    calls,
    ack: () => calls.push("ack"),
    nak: () => calls.push("nak"),
    term: () => calls.push("term"),
    working: () => calls.push("working"),
  };
}

test("covers: a stream subject captures a wanted subject only when every match of it is captured", () => {
  for (const [stream, wanted, expected] of [
    ["telemetry.>", "telemetry.v1", true],
    ["telemetry.>", "telemetry.v1.speed", true],
    ["telemetry.>", "telemetry.>", true],
    ["telemetry.>", "telemetry.*", true],
    ["telemetry.>", "telemetry", false],
    ["telemetry.*", "telemetry.v1", true],
    ["telemetry.*", "telemetry.*", true],
    ["telemetry.*", "telemetry.>", false],
    ["telemetry.*", "telemetry.v1.speed", false],
    ["telemetry.v1", "telemetry.v1", true],
    ["telemetry.v1", "telemetry.*", false],
    ["telemetry.v1", "telemetry.v2", false],
    ["orders.*.created", "orders.eu.created", true],
    ["orders.*.created", "orders.eu.deleted", false],
    [">", "anything.at.all", true],
  ]) {
    assert.equal(covers(stream, wanted), expected, `${stream} covers ${wanted}`);
  }
});

test("toMessage keeps the payload bytes, the headers and the stream sequence", () => {
  const headers = new Map([
    ["Trace", ["abc"]],
    ["Tag", ["a", "b"]],
  ]);
  const m = toMessage(jsMsg(42, '{"speed":88}', { headers }));
  assert.equal(m.value.toString(), '{"speed":88}');
  assert.deepEqual(m.headers, { Trace: "abc", Tag: ["a", "b"] });
  assert.equal(m.offset, "42");
  assert.equal(m.seq, 42);
  assert.equal(m.timestamp, "1765144000123");
});

test("a request names its stream and sequences in x-nats-source and derives the idempotency key from them", () => {
  const messages = [toMessage(jsMsg(7, '{"a":1}')), toMessage(jsMsg(9, '{"a":2}'))];
  const [request] = buildRequests(messages, null, null, sinkCfg(), natsOrigin("TELEMETRY"));
  assert.equal(request.body, '{"a":1}\n{"a":2}\n');
  assert.equal(request.source, "TELEMETRY/7-9");
  assert.equal(request.sourceHeader, "x-nats-source");
  assert.equal(request.key, "TELEMETRY-7-9");
  assert.equal(request.label, "TELEMETRY");
});

test("PAYLOAD=envelope carries stream, subject, sequence, timestamp and headers", () => {
  const messages = [toMessage(jsMsg(7, '{"a":1}', { headers: new Map([["Trace", ["abc"]]]) }))];
  const [request] = buildRequests(messages, null, null, sinkCfg({ PAYLOAD: "envelope", BODY_FORMAT: "single" }), natsOrigin("TELEMETRY"));
  assert.deepEqual(JSON.parse(request.body), { stream: "TELEMETRY", subject: "telemetry.v1", sequence: 7, timestamp: "1765144000123", headers: { Trace: "abc" }, value: { a: 1 } });
});

test("dead-letter headers: the original's headers without Nats-*, plus where it came from and why", () => {
  const m = toMessage(jsMsg(42, "x", { headers: new Map([["Trace", ["abc"]], ["Nats-Msg-Id", ["id-1"]], ["nats-expected-stream", ["S"]]]), deliveryCount: 3 }));
  const h = Object.fromEntries(dlqHeaders(m, "TELEMETRY", "http-sink", 422));
  assert.deepEqual(h, {
    Trace: "abc",
    "Dlq-Original-Subject": "telemetry.v1",
    "Dlq-Original-Stream": "TELEMETRY",
    "Dlq-Original-Stream-Sequence": "42",
    "Dlq-Original-Consumer": "http-sink",
    "Dlq-Original-Timestamp": "2025-12-07T21:46:40.123Z",
    "Dlq-Delivery-Attempts": "3",
    "Dlq-Failure-Reason": "endpoint refused the record with HTTP 422",
  });
});

test("Inbox hands messages over in arrival order, at most `max` at a time", async () => {
  const inbox = new Inbox(10);
  for (let seq = 1; seq <= 5; seq++) assert.equal(await inbox.push(toMessage(jsMsg(seq, "x"))), "queued");
  assert.deepEqual((await inbox.take(3)).map((m) => m.seq), [1, 2, 3]);
  assert.deepEqual((await inbox.take(3)).map((m) => m.seq), [4, 5]);
  assert.equal(inbox.inHand().length, 5); // taken is not finished
});

test("Inbox.take waits for the first message", async () => {
  const inbox = new Inbox(10);
  const taken = inbox.take(5);
  await inbox.push(toMessage(jsMsg(1, "x")));
  assert.deepEqual((await taken).map((m) => m.seq), [1]);
});

test("Inbox.take with a wait collects what arrives meanwhile and returns early when the batch is full", async () => {
  const inbox = new Inbox(10);
  await inbox.push(toMessage(jsMsg(1, "x")));
  const t0 = Date.now();
  const taken = inbox.take(3, 5000);
  await inbox.push(toMessage(jsMsg(2, "x")));
  await inbox.push(toMessage(jsMsg(3, "x")));
  assert.deepEqual((await taken).map((m) => m.seq), [1, 2, 3]);
  assert.ok(Date.now() - t0 < 2000, "a full batch does not wait out BATCH_MAX_WAIT");
  await inbox.push(toMessage(jsMsg(4, "x")));
  const t1 = Date.now();
  assert.deepEqual((await inbox.take(3, 60)).map((m) => m.seq), [4]);
  assert.ok(Date.now() - t1 >= 50, "a batch that is not full waits BATCH_MAX_WAIT");
});

test("Inbox.push waits while the inbox is full", async () => {
  const inbox = new Inbox(2);
  await inbox.push(toMessage(jsMsg(1, "x")));
  await inbox.push(toMessage(jsMsg(2, "x")));
  let third = "waiting";
  const pushed = inbox.push(toMessage(jsMsg(3, "x"))).then((r) => (third = r));
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(third, "waiting");
  await inbox.take(2);
  await pushed;
  assert.equal(third, "queued");
});

test("a redelivered copy of a message still in hand is not queued twice; the newest delivery is the one acknowledged", async () => {
  const inbox = new Inbox(10);
  const first = jsMsg(1, "x");
  const again = jsMsg(1, "x", { deliveryCount: 2 });
  await inbox.push(toMessage(first));
  assert.equal(await inbox.push(toMessage(again)), "in-hand");
  const [m] = await inbox.take(10);
  assert.equal(inbox.inHand().length, 1);
  m.js.ack();
  assert.deepEqual(again.calls, ["ack"]);
  assert.deepEqual(first.calls, []);
});

test("a redelivered copy of a finished message is acknowledged again and not sent", async () => {
  const inbox = new Inbox(10);
  await inbox.push(toMessage(jsMsg(1, "x")));
  const [m] = await inbox.take(10);
  inbox.done(m);
  const again = jsMsg(1, "x", { deliveryCount: 2 });
  assert.equal(await inbox.push(toMessage(again)), "done");
  assert.deepEqual(again.calls, ["ack"]);
  assert.equal(inbox.inHand().length, 0);
});

test("a redelivered message OLDER than a finished one is still sent: only exact sequences count as done", async () => {
  const inbox = new Inbox(10);
  await inbox.push(toMessage(jsMsg(8, "x")));
  await inbox.push(toMessage(jsMsg(9, "x")));
  for (const m of await inbox.take(10)) inbox.done(m);
  // 7 was lost on the way the first time and comes again after 8 and 9 were delivered
  assert.equal(await inbox.push(toMessage(jsMsg(7, "x", { deliveryCount: 2 }))), "queued");
  assert.deepEqual((await inbox.take(10)).map((m) => m.seq), [7]);
});

test("Inbox.hold keeps messages back until release, then hands them over in stream order", async () => {
  const inbox = new Inbox(10);
  inbox.hold();
  for (const seq of [12, 3, 11, 2, 1]) assert.equal(await inbox.push(toMessage(jsMsg(seq, "x"))), "held");
  assert.equal(inbox.inHand().length, 5, "held messages are in hand: kept alive, handed back on shutdown");
  let taken = null;
  const taking = inbox.take(10).then((t) => (taken = t));
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(taken, null, "nothing is handed over while holding");
  assert.equal(await inbox.push(toMessage(jsMsg(3, "x", { deliveryCount: 2 }))), "in-hand");
  assert.equal(inbox.release(), 5);
  await taking;
  assert.deepEqual(taken.map((m) => m.seq), [1, 2, 3, 11, 12]);
  assert.equal(await inbox.push(toMessage(jsMsg(13, "x"))), "queued"); // back to normal
  assert.equal(inbox.release(), 0);
});

test("Inbox forgets the oldest finished sequences beyond its limit", async () => {
  const inbox = new Inbox(10, 3);
  for (let seq = 1; seq <= 5; seq++) {
    await inbox.push(toMessage(jsMsg(seq, "x")));
    inbox.done((await inbox.take(1))[0]);
  }
  assert.equal(await inbox.push(toMessage(jsMsg(5, "x"))), "done");
  assert.equal(await inbox.push(toMessage(jsMsg(1, "x"))), "queued"); // forgotten: sent again rather than lost
});

test("Inbox.close wakes a waiting take and a waiting push", async () => {
  const inbox = new Inbox(1);
  const taken = inbox.take(1);
  inbox.close();
  assert.equal(await taken, null);
  assert.equal(await inbox.push(toMessage(jsMsg(1, "x"))), "closed");
});

test("delivered records are acknowledged, a refused one is terminated after its dead letter is stored", async () => {
  const raw = [jsMsg(1, '{"ok":1}'), jsMsg(2, "POISON"), jsMsg(3, '{"ok":3}')];
  const messages = raw.map(toMessage);
  const dead = [];
  const order = [];
  await sendChunk({
    messages,
    origin: natsOrigin("TELEMETRY"),
    sink: sinkCfg({ DLQ_ENABLED: "true" }),
    post: async (request) => ({ status: request.body.includes("POISON") ? 422 : 200 }),
    sleep: async () => {},
    toDlq: async (batch, status) => {
      dead.push([batch.map((m) => m.seq), status]);
      order.push("dlq");
    },
    log: () => {},
    onDone: (batch, outcome) => {
      for (const m of batch) (outcome === "delivered" ? m.js.ack() : m.js.term(), order.push(`${outcome}:${m.seq}`));
    },
  });
  assert.deepEqual(raw.map((m) => m.calls), [["ack"], ["term"], ["ack"]]);
  assert.deepEqual(dead, [[[2], 422]]);
  assert.deepEqual(order, ["delivered:1", "dlq", "rejected:2", "delivered:3"]);
});

test("settings: NATS_URL selects NATS and uses the names of the Condense NATS connectors", () => {
  const cfg = loadConfig({ ...base, NATS_URL: "nats://a:4222, nats://b:4222", STREAM_SUBJECTS: "telemetry.>, alerts.*", ACK_WAIT: "30s", BATCH_MAX_WAIT: "250ms", BATCH_MAX_MESSAGES: "50", NATS_DELIVER_POLICY: "new", DLQ_ENABLED: "true" });
  assert.equal(cfg.source, "nats");
  assert.deepEqual(cfg.nats.servers, ["nats://a:4222", "nats://b:4222"]);
  assert.deepEqual(cfg.nats.subjects, ["telemetry.>", "alerts.*"]);
  assert.equal(cfg.nats.ackWaitMs, 30000);
  assert.equal(cfg.nats.batchMaxWaitMs, 250);
  assert.equal(cfg.sink.batchSize, 50);
  assert.equal(cfg.nats.deliverPolicy, "new");
  assert.equal(cfg.nats.dlq, true);
  assert.equal(cfg.nats.maxAckPending, 1000);
});

test("settings: defaults read the whole stream, wait 60 s for an acknowledgement and send at once", () => {
  const { nats, source } = loadConfig(base);
  assert.equal(source, "nats");
  assert.deepEqual([nats.deliverPolicy, nats.ackWaitMs, nats.batchMaxWaitMs, nats.dlq, nats.tls], ["all", 60000, 0, false, null]);
});

test("settings: without NATS_URL the connector reads Kafka as before", () => {
  const cfg = loadConfig({ KAFKA_BROKERS: "k:9092", INPUT_TOPICS: "t", HTTP_URL: "https://example.com/in" });
  assert.equal(cfg.source, "kafka");
  assert.equal(cfg.nats, null);
  assert.equal(loadConfig({ KAFKA_BOOTSTRAP_SERVERS: "k:9092", KAFKA_TOPIC: "t", HTTP_URL: "https://example.com/in" }).kafka.brokers[0], "k:9092");
});

test("settings that cannot work are refused at start, naming the variable", () => {
  for (const [extra, pattern] of [
    [{ KAFKA_BROKERS: "k:9092" }, /both NATS_URL and KAFKA_BROKERS are set: set SOURCE_BROKER=nats or SOURCE_BROKER=kafka/],
    [{ SOURCE_BROKER: "pulsar" }, /SOURCE_BROKER must be kafka or nats/],
    [{ STREAM_NAME: "" }, /missing required variable\(s\): STREAM_NAME/],
    [{ CONSUMER_NAME: " " }, /CONSUMER_NAME/],
    [{ STREAM_SUBJECTS: "a..b" }, /STREAM_SUBJECTS has an invalid subject/],
    [{ STREAM_SUBJECTS: "a.>.b" }, /invalid subject/],
    [{ STREAM_SUBJECTS: "a.b*" }, /invalid subject/],
    [{ NATS_AUTH_MECHANISM: "token" }, /NATS_AUTH_MECHANISM must be one of/],
    [{ NATS_AUTH_MECHANISM: "TOKEN" }, /needs NATS_TOKEN/],
    [{ NATS_AUTH_MECHANISM: "USERNAME_PASSWORD", NATS_USERNAME: "u" }, /needs NATS_PASSWORD/],
    [{ NATS_AUTH_MECHANISM: "JWT_NKEY", NATS_JWT: "j" }, /needs NATS_NKEY/],
    [{ NATS_AUTH_MECHANISM: "JWT_NKEY_FILE" }, /NATS_CREDS_FILE or NATS_CREDS/],
    [{ NATS_CREDS_FILE: "/x.creds" }, /NATS_AUTH_MECHANISM is not JWT_NKEY_FILE/],
    [{ NATS_TLS_CA: "pem" }, /NATS_TLS_ENABLED is not true/],
    [{ NATS_TLS_ENABLED: "true", NATS_TLS_MODE: "MUTUAL_TLS" }, /needs NATS_TLS_CERT and NATS_TLS_KEY/],
    [{ NATS_TLS_ENABLED: "true", NATS_TLS_MODE: "TWO_WAY" }, /NATS_TLS_MODE must be/],
    [{ NATS_TLS_ENABLED: "true", NATS_TLS_INSECURE_SKIP_VERIFY: "true" }, /not supported/],
    [{ ACK_WAIT: "soon" }, /ACK_WAIT must be a duration/],
    [{ ACK_WAIT: "200ms" }, /ACK_WAIT must be at least 1000 ms/],
    [{ NATS_DELIVER_POLICY: "earliest" }, /NATS_DELIVER_POLICY must be one of all, last, new/],
    [{ BATCH_SIZE: "500", MAX_ACK_PENDING: "400" }, /MAX_ACK_PENDING must be at least BATCH_SIZE/],
    [{ DLQ_TOPIC: "dead" }, /DLQ_TOPIC is a Kafka setting; with NATS use DLQ_ENABLED=true/],
    [{ START_FROM: "earliest" }, /use NATS_DELIVER_POLICY/],
    [{ INPUT_TOPICS: "t" }, /use STREAM_NAME and STREAM_SUBJECTS/],
    [{ HTTP_HEADERS: '{"x-nats-source":"me"}' }, /cannot set "x-nats-source"/],
  ]) {
    assert.throws(() => loadConfig({ ...base, ...extra }), (err) => err instanceof ConfigError && pattern.test(err.message), JSON.stringify(extra));
  }
  const kafka = { KAFKA_BROKERS: "k:9092", INPUT_TOPICS: "t", HTTP_URL: "https://example.com/in" };
  assert.throws(() => loadConfig({ ...kafka, DLQ_ENABLED: "true" }), /with Kafka use DLQ_TOPIC/);
  assert.equal(loadConfig({ ...kafka, DLQ_ENABLED: "false" }).source, "kafka"); // a default left in a shared settings file is not an error
  assert.throws(() => loadConfig({ ...kafka, SOURCE_BROKER: "nats" }), /SOURCE_BROKER=nats needs NATS_URL/);
  assert.equal(loadConfig({ ...kafka, SOURCE: "condense" }).source, "kafka"); // an unrelated variable of the platform is not ours
});

test("credentials inside NATS_URL are refused, and the message does not repeat them", () => {
  // The client library ignores them, and every form of masking misses some spelling (u:p@h, a password with "/" or "@").
  for (const url of ["nats://user:s3cret@a:4222", "user:s3cret@a:4222", "nats://tok3n@a:4222", "nats://a:4222,nats://u:pa/ss@b:4222"]) {
    assert.throws(
      () => loadConfig({ ...base, NATS_URL: url }),
      (err) => err instanceof ConfigError && /NATS_URL cannot carry/.test(err.message) && !/s3cret|tok3n|pa\/ss/.test(err.message),
      url,
    );
  }
});

test("SOURCE_BROKER says which broker to read when a platform sets the variables of both", () => {
  const both = { ...base, KAFKA_BROKERS: "k:9092", INPUT_TOPICS: "t", START_FROM: "earliest", DLQ_TOPIC: "dead", DLQ_ENABLED: "true" };
  const asNats = loadConfig({ ...both, SOURCE_BROKER: "NATS" });
  assert.equal(asNats.source, "nats");
  assert.equal(asNats.sink.dlqTopic, "<subject>.dlq");
  // The other broker's settings are named in a warning, not silently unused and not a reason to refuse the start.
  assert.deepEqual(asNats.warnings.map((w) => w.split(" ")[0]), ["DLQ_TOPIC", "START_FROM", "INPUT_TOPICS"]);
  assert.ok(asNats.warnings.every((w) => w.endsWith("(ignored)")));
  const asKafka = loadConfig({ ...both, SOURCE_BROKER: "kafka" });
  assert.equal(asKafka.source, "kafka");
  assert.equal(asKafka.nats, null);
  assert.equal(asKafka.sink.dlqTopic, "dead");
  assert.match(asKafka.warnings.join(), /DLQ_ENABLED is a NATS setting; with Kafka use DLQ_TOPIC \(ignored\)/);
  // The hint to set NATS_URL is not given to someone who chose Kafka on purpose.
  assert.throws(() => loadConfig({ ...base, SOURCE_BROKER: "kafka" }), (err) => /missing required variable\(s\): KAFKA_BROKERS, INPUT_TOPICS$/.test(err.message));
});

test("a client certificate without MUTUAL_TLS is ignored with a warning, not silently", () => {
  const cfg = loadConfig({ ...base, NATS_TLS_ENABLED: "true", NATS_TLS_MODE: "ONE_WAY_TLS", NATS_TLS_CERT: "CERT", NATS_TLS_KEY: "KEY" });
  assert.match(cfg.warnings.join(), /NATS_TLS_CERT and NATS_TLS_KEY are ignored/);
  assert.deepEqual(loadConfig(base).warnings, []);
});

test("deadLetterPattern: what a stream must capture to hold every dead letter of a subject pattern", () => {
  assert.deepEqual(["orders.created", "orders.*", "orders.>", ">"].map(deadLetterPattern), ["orders.created.dlq", "orders.*.dlq", "orders.>", ">"]);
  // a stream that lists single dead-letter subjects holds the sample (orders.x.dlq) but not every dead letter of orders.*
  const captures = (subjects, pattern) => subjects.some((s) => covers(s, deadLetterPattern(pattern)));
  assert.equal(captures(["orders.*", "orders.x.dlq"], "orders.*"), false);
  assert.equal(captures(["orders.*", "orders.*.dlq"], "orders.*"), true);
  assert.equal(captures(["orders.>"], "orders.*"), true);
  assert.equal(captures(["orders.>"], "orders.>"), true);
  assert.equal(captures(["orders.*.dlq", "orders.*"], "orders.>"), false);
});

test("sampleSubject: one subject a pattern matches, to look up the stream of its dead letters", () => {
  assert.deepEqual(["orders.created", "orders.*", "orders.>", "a.*.c.>"].map(sampleSubject), ["orders.created", "orders.x", "orders.x", "a.x.c.x"]);
});

test("connection options: each NATS_AUTH_MECHANISM picks its authenticator; TLS material is passed as PEM", () => {
  const used = [];
  const authenticators = Object.fromEntries(
    ["credsAuthenticator", "jwtAuthenticator", "nkeyAuthenticator", "tokenAuthenticator", "usernamePasswordAuthenticator"].map((name) => [name, (...args) => (used.push([name, ...args.map((a) => (typeof a === "string" ? a : new TextDecoder().decode(a)))]), name)]),
  );
  const options = (extra) => connectOptions(loadConfig({ ...base, ...extra }).nats, authenticators);
  assert.equal(options({}).authenticator, undefined);
  assert.equal(options({}).tls, undefined);
  assert.equal(options({}).maxReconnectAttempts, -1);
  options({ NATS_AUTH_MECHANISM: "TOKEN", NATS_TOKEN: "t0" });
  options({ NATS_AUTH_MECHANISM: "USERNAME_PASSWORD", NATS_USERNAME: "u", NATS_PASSWORD: "p" });
  options({ NATS_AUTH_MECHANISM: "NKEY", NATS_USER_SEED: "SUSEED" });
  options({ NATS_AUTH_MECHANISM: "JWT_NKEY", NATS_JWT: "jwt", NATS_NKEY: "SUKEY" });
  options({ NATS_AUTH_MECHANISM: "JWT_NKEY_FILE", NATS_CREDS: "CREDS CONTENT" });
  assert.deepEqual(used, [
    ["tokenAuthenticator", "t0"],
    ["usernamePasswordAuthenticator", "u", "p"],
    ["nkeyAuthenticator", "SUSEED"],
    ["jwtAuthenticator", "jwt", "SUKEY"],
    ["credsAuthenticator", "CREDS CONTENT"],
  ]);
  assert.deepEqual(options({ NATS_TLS_ENABLED: "true" }).tls, {});
  assert.deepEqual(options({ NATS_TLS_ENABLED: "true", NATS_TLS_CA: "-----BEGIN CERTIFICATE-----\\nAAA\\n-----END CERTIFICATE-----" }).tls, { ca: "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----" });
  assert.deepEqual(options({ NATS_TLS_ENABLED: "true", NATS_TLS_MODE: "MUTUAL_TLS", NATS_TLS_CERT: "CERT", NATS_TLS_KEY: "KEY" }).tls, { cert: "CERT", key: "KEY" });
  // a client certificate without MUTUAL_TLS is not presented
  assert.deepEqual(options({ NATS_TLS_ENABLED: "true", NATS_TLS_CERT: "CERT", NATS_TLS_KEY: "KEY" }).tls, {});
});
