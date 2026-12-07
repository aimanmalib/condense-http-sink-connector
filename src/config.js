// Reads and validates the connector settings from environment variables.
// Every value that an operator may want to change lives here, so index.js and sink.js never read process.env.

const BODY_FORMATS = ["ndjson", "json-array", "single"];
const PAYLOADS = ["value", "envelope"];
const ON_REJECT = ["drop", "stop"];

export class ConfigError extends Error {}

function list(raw) {
  return (raw || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function int(env, name, fallback, min) {
  const raw = env[name];
  if (raw === undefined || raw === "") return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min) throw new ConfigError(`${name} must be an integer >= ${min}, got "${raw}"`);
  return n;
}

function oneOf(env, name, allowed, fallback) {
  const v = (env[name] || fallback).trim().toLowerCase();
  if (!allowed.includes(v)) throw new ConfigError(`${name} must be one of ${allowed.join(", ")}, got "${env[name]}"`);
  return v;
}

// Go-style durations, as the Condense NATS connectors take them: 500ms, 2s, 1m, 1h. A bare number is seconds.
function duration(env, name, fallbackMs, minMs = 0) {
  const raw = (env[name] ?? "").trim();
  if (!raw) return fallbackMs;
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)?$/.exec(raw);
  if (!m) throw new ConfigError(`${name} must be a duration such as 500ms, 2s or 1m, got "${raw}"`);
  const ms = Math.round(Number(m[1]) * { ms: 1, s: 1000, m: 60000, h: 3600000 }[m[2] || "s"]);
  if (ms < minMs) throw new ConfigError(`${name} must be at least ${minMs} ms, got "${raw}"`);
  return ms;
}

function bool(env, name, fallback = false) {
  const raw = (env[name] ?? "").trim().toLowerCase();
  if (!raw) return fallback;
  if (["true", "1", "t", "yes"].includes(raw)) return true;
  if (["false", "0", "f", "no"].includes(raw)) return false;
  throw new ConfigError(`${name} must be true or false, got "${env[name]}"`);
}

// Inline PEM, possibly with escaped line breaks (a value pasted into a one-line settings field).
const pem = (raw) => (raw || "").replace(/\\n/g, "\n").trim();

const NATS_AUTH = ["NONE", "JWT_NKEY_FILE", "JWT_NKEY", "NKEY", "TOKEN", "USERNAME_PASSWORD"];
// One subject token: no spaces, dots or wildcards inside it. `*` and a final `>` are whole tokens.
function subjects(raw, name) {
  const out = list(raw);
  for (const s of out) {
    const tokens = s.split(".");
    const bad = tokens.some((t, i) => !t || /[\s]/.test(t) || (t === ">" && i !== tokens.length - 1) || (t.length > 1 && /[*>]/.test(t)));
    if (bad) throw new ConfigError(`${name} has an invalid subject: "${s}"`);
  }
  return out;
}

// NATS JetStream as the source. The variable names and values are the ones the Condense NATS connectors use
// (github.com/condense-io/nats-kafka-sink-connector), so one set of settings works for both.
function nats(env, servers, batchSize, warnings) {
  // The client library ignores a user name, password or token inside the URL, and a URL in a log line would show it.
  if (servers.some((u) => u.includes("@"))) {
    throw new ConfigError("NATS_URL cannot carry a user name, password or token; use NATS_AUTH_MECHANISM with NATS_USERNAME and NATS_PASSWORD, or NATS_TOKEN");
  }
  const missing = ["STREAM_NAME", "STREAM_SUBJECTS", "CONSUMER_NAME"].filter((n) => !(env[n] || "").trim());
  if (missing.length) throw new ConfigError(`missing required variable(s): ${missing.join(", ")}`);
  const mechanism = (env.NATS_AUTH_MECHANISM || "NONE").trim();
  if (!NATS_AUTH.includes(mechanism)) throw new ConfigError(`NATS_AUTH_MECHANISM must be one of ${NATS_AUTH.join(", ")}, got "${env.NATS_AUTH_MECHANISM}"`);
  const need = {
    JWT_NKEY: ["NATS_JWT", "NATS_NKEY"],
    NKEY: ["NATS_USER_SEED"],
    TOKEN: ["NATS_TOKEN"],
    USERNAME_PASSWORD: ["NATS_USERNAME", "NATS_PASSWORD"],
  }[mechanism] || [];
  const unset = need.filter((n) => !env[n]);
  if (unset.length) throw new ConfigError(`NATS_AUTH_MECHANISM=${mechanism} needs ${unset.join(" and ")}`);
  if (mechanism === "JWT_NKEY_FILE" && !env.NATS_CREDS_FILE && !env.NATS_CREDS) {
    throw new ConfigError("NATS_AUTH_MECHANISM=JWT_NKEY_FILE needs NATS_CREDS_FILE or NATS_CREDS");
  }
  if (env.NATS_CREDS_FILE && mechanism !== "JWT_NKEY_FILE") throw new ConfigError("NATS_CREDS_FILE is set but NATS_AUTH_MECHANISM is not JWT_NKEY_FILE");

  const tlsEnabled = bool(env, "NATS_TLS_ENABLED");
  const tlsMode = (env.NATS_TLS_MODE || "").trim();
  if (tlsMode && !["ONE_WAY_TLS", "MUTUAL_TLS"].includes(tlsMode)) throw new ConfigError(`NATS_TLS_MODE must be ONE_WAY_TLS or MUTUAL_TLS, got "${env.NATS_TLS_MODE}"`);
  if (!tlsEnabled && (tlsMode || env.NATS_TLS_CA || env.NATS_TLS_CERT || env.NATS_TLS_KEY)) {
    throw new ConfigError("NATS_TLS_* is set but NATS_TLS_ENABLED is not true: the connection would not use TLS");
  }
  if (tlsMode === "MUTUAL_TLS" && !(env.NATS_TLS_CERT && env.NATS_TLS_KEY)) throw new ConfigError("NATS_TLS_MODE=MUTUAL_TLS needs NATS_TLS_CERT and NATS_TLS_KEY");
  if (tlsMode !== "MUTUAL_TLS" && (env.NATS_TLS_CERT || env.NATS_TLS_KEY)) {
    warnings.push("NATS_TLS_CERT and NATS_TLS_KEY are ignored: no client certificate is presented unless NATS_TLS_MODE=MUTUAL_TLS");
  }
  if (bool(env, "NATS_TLS_INSECURE_SKIP_VERIFY")) {
    throw new ConfigError("NATS_TLS_INSECURE_SKIP_VERIFY is not supported: give the server's CA in NATS_TLS_CA instead");
  }

  const ackWaitMs = duration(env, "ACK_WAIT", 60000, 1000);
  const maxAckPending = int(env, "MAX_ACK_PENDING", Math.max(1000, 4 * batchSize), 1);
  if (maxAckPending < batchSize) throw new ConfigError(`MAX_ACK_PENDING must be at least BATCH_SIZE (${batchSize}), or a batch could never fill`);
  return {
    servers,
    name: (env.NATS_CLIENT_NAME || "").trim() || "condense-http-sink",
    stream: env.STREAM_NAME.trim(),
    subjects: subjects(env.STREAM_SUBJECTS, "STREAM_SUBJECTS"),
    consumer: env.CONSUMER_NAME.trim(),
    auth: {
      mechanism,
      credsFile: (env.NATS_CREDS_FILE || "").trim(),
      creds: env.NATS_CREDS || "",
      jwt: (env.NATS_JWT || "").trim(),
      nkey: (env.NATS_NKEY || "").trim(),
      seed: (env.NATS_USER_SEED || "").trim(),
      token: env.NATS_TOKEN || "",
      username: env.NATS_USERNAME || "",
      password: env.NATS_PASSWORD || "",
    },
    tls: tlsEnabled
      ? { ca: pem(env.NATS_TLS_CA), cert: tlsMode === "MUTUAL_TLS" ? pem(env.NATS_TLS_CERT) : "", key: tlsMode === "MUTUAL_TLS" ? pem(env.NATS_TLS_KEY) : "" }
      : null,
    ackWaitMs,
    maxAckPending,
    deliverPolicy: oneOf(env, "NATS_DELIVER_POLICY", ["all", "last", "new"], "all"),
    // How long a batch that is not full waits for more messages after its first one. 0 = send what is there.
    batchMaxWaitMs: duration(env, "BATCH_MAX_WAIT", 0),
    dlq: bool(env, "DLQ_ENABLED"),
  };
}

// RFC 9110 field value: visible ASCII, Latin-1 (obs-text), space and tab. new Headers() lets other control characters
// through, and fetch then refuses every request.
const FIELD_VALUE = /^[\t\x20-\x7e\x80-\xff]*$/;
// fetch strips leading and trailing HTTP whitespace (tab, CR, LF, space) before it checks a value.
const trimHttp = (v) => v.replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "");

// Set by the connector itself; a copy in HTTP_HEADERS would be merged into a broken value or make every request fail.
const RESERVED_HEADERS = ["content-type", "content-length", "content-encoding", "user-agent", "host", "transfer-encoding", "connection", "x-kafka-source", "x-nats-source"];

function headers(raw) {
  if (!raw) return {};
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new ConfigError('HTTP_HEADERS must be a JSON object, e.g. {"Authorization":"Bearer ..."}');
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new ConfigError("HTTP_HEADERS must be a JSON object");
  const out = {};
  for (const [k, v] of Object.entries(parsed)) {
    const name = k.toLowerCase();
    if (typeof v !== "string") throw new ConfigError(`HTTP_HEADERS value for "${k}" must be a string`);
    if (!FIELD_VALUE.test(trimHttp(v))) throw new ConfigError(`HTTP_HEADERS has an invalid header value for "${k}" (control characters, or beyond Latin-1)`);
    if (RESERVED_HEADERS.includes(name)) {
      throw new ConfigError(`HTTP_HEADERS cannot set "${k}"${name === "user-agent" ? " (use HTTP_USER_AGENT)" : ""}`);
    }
    if (name in out) throw new ConfigError(`HTTP_HEADERS sets "${k}" twice`);
    out[name] = v;
  }
  try {
    new Headers(out);
  } catch {
    throw new ConfigError("HTTP_HEADERS has an invalid header name or value");
  }
  return out;
}

// A header the connector sets itself. "none" turns it off.
function headerName(env, name, fallback) {
  const v = (env[name] ?? fallback).trim().toLowerCase();
  if (v === "none" || v === "") return "";
  try {
    new Headers({ [v]: "x" });
  } catch {
    throw new ConfigError(`${name} is not a valid header name: "${env[name]}"`);
  }
  if (RESERVED_HEADERS.includes(v)) throw new ConfigError(`${name} cannot be "${v}"`);
  return v;
}

// OAuth 2.0 client credentials (RFC 6749 §4.4). Off unless OAUTH2_TOKEN_URL is set.
function oauth2(env) {
  const tokenUrl = (env.OAUTH2_TOKEN_URL || "").trim();
  if (!tokenUrl) return null;
  let parsed;
  try {
    parsed = new URL(tokenUrl);
    if (!["http:", "https:"].includes(parsed.protocol)) throw new Error();
  } catch {
    throw new ConfigError("OAUTH2_TOKEN_URL must be an http(s) URL");
  }
  if (parsed.username || parsed.password) {
    throw new ConfigError("OAUTH2_TOKEN_URL cannot carry a user name or password; use OAUTH2_CLIENT_ID and OAUTH2_CLIENT_SECRET");
  }
  const clientId = env.OAUTH2_CLIENT_ID || "";
  const clientSecret = env.OAUTH2_CLIENT_SECRET || "";
  if (!clientId || !clientSecret) throw new ConfigError("OAUTH2_TOKEN_URL needs OAUTH2_CLIENT_ID and OAUTH2_CLIENT_SECRET");
  return {
    tokenUrl,
    clientId,
    clientSecret,
    scope: (env.OAUTH2_SCOPE || "").trim(),
    audience: (env.OAUTH2_AUDIENCE || "").trim(),
    authMethod: oneOf(env, "OAUTH2_AUTH_METHOD", ["basic", "post"], "basic"),
  };
}

function statuses(raw) {
  const list = (raw || "400,422").split(",").map((s) => s.trim()).filter(Boolean);
  const out = list.map(Number);
  if (!out.length || out.some((n) => !Number.isInteger(n) || n < 400 || n > 499 || n === 408 || n === 429)) {
    throw new ConfigError(`REJECT_STATUSES must be 4xx codes other than 408 and 429, got "${raw}"`);
  }
  return out;
}

export function loadConfig(env, version = "0.0.0") {
  const natsServers = list(env.NATS_URL);
  const brokers = list(env.KAFKA_BROKERS || env.KAFKA_BOOTSTRAP_SERVERS);
  // NATS_URL selects NATS JetStream; without it the connector reads Kafka, as it always has. A platform may set the
  // variables of both for every connector: then SOURCE_BROKER says which one this connector reads, and the other
  // broker's settings are ignored with a warning instead of refused.
  const chosen = (env.SOURCE_BROKER || "").trim().toLowerCase();
  if (chosen && !["kafka", "nats"].includes(chosen)) throw new ConfigError(`SOURCE_BROKER must be kafka or nats, got "${env.SOURCE_BROKER}"`);
  if (!chosen && natsServers.length && brokers.length) {
    throw new ConfigError("both NATS_URL and KAFKA_BROKERS are set: set SOURCE_BROKER=nats or SOURCE_BROKER=kafka to say which one this connector reads");
  }
  if (chosen === "nats" && !natsServers.length) throw new ConfigError("SOURCE_BROKER=nats needs NATS_URL");
  const source = chosen || (natsServers.length ? "nats" : "kafka");
  const warnings = [];
  const topics = list(env.INPUT_TOPICS || env.INPUT_TOPIC || env.KAFKA_TOPIC);
  const url = (env.HTTP_URL || "").trim();
  const missing = [];
  if (source === "kafka" && !brokers.length) missing.push("KAFKA_BROKERS");
  if (source === "kafka" && !topics.length) missing.push("INPUT_TOPICS");
  if (!url) missing.push("HTTP_URL");
  if (missing.length) {
    const hint = source === "kafka" && !brokers.length && !chosen ? " (or NATS_URL to read from NATS JetStream)" : "";
    throw new ConfigError(`missing required variable(s): ${missing.join(", ")}${hint}`);
  }
  // A setting of the broker that is not read would be silently unused: refused, unless SOURCE_BROKER made the choice
  // explicit (then the environment is expected to hold both sets).
  const other = (name, use) => {
    const message = `${name} is a ${source === "nats" ? "Kafka" : "NATS"} setting; with ${source === "nats" ? "NATS" : "Kafka"} use ${use}`;
    if (!chosen) throw new ConfigError(message);
    warnings.push(`${message} (ignored)`);
  };
  if (source === "nats") {
    for (const [name, use] of [["DLQ_TOPIC", "DLQ_ENABLED=true"], ["START_FROM", "NATS_DELIVER_POLICY"], ["INPUT_TOPICS", "STREAM_NAME and STREAM_SUBJECTS"]]) {
      if ((env[name] || "").trim()) other(name, use);
    }
  } else if (bool(env, "DLQ_ENABLED")) {
    other("DLQ_ENABLED", "DLQ_TOPIC");
  }

  let parsedUrl;
  try {
    parsedUrl = new URL(url);
  } catch {
    throw new ConfigError("HTTP_URL is not a valid URL");
  }
  if (!["http:", "https:"].includes(parsedUrl.protocol)) throw new ConfigError("HTTP_URL must start with http:// or https://");
  if (parsedUrl.username || parsedUrl.password) throw new ConfigError("HTTP_URL cannot carry a user name or password; use HTTP_HEADERS");

  const username = env.KAFKA_USERNAME || "";
  const password = env.KAFKA_PASSWORD || "";
  if (Boolean(username) !== Boolean(password)) throw new ConfigError("set both KAFKA_USERNAME and KAFKA_PASSWORD, or neither");

  // BATCH_MAX_MESSAGES is the name the Condense NATS connectors use for the same setting.
  const batchSize = int(env, env.BATCH_SIZE ? "BATCH_SIZE" : "BATCH_MAX_MESSAGES", 100, 1);
  const cfg = {
    source,
    warnings,
    nats: source === "nats" ? nats(env, natsServers, batchSize, warnings) : null,
    kafka: {
      brokers,
      clientId: env.KAFKA_CLIENT_ID || "condense-http-sink",
      groupId: env.KAFKA_GROUP_ID || "condense-http-sink",
      username,
      password,
      saslMechanism: oneOf(env, "KAFKA_SASL_MECHANISM", ["scram-sha-512", "scram-sha-256", "plain"], "scram-sha-512"),
      ssl: oneOf(env, "KAFKA_SSL", ["true", "false"], "false") === "true",
      topics,
      fromBeginning: oneOf(env, "START_FROM", ["latest", "earliest"], "latest") === "earliest",
    },
    http: {
      url,
      // Logs show the origin only: a path or query string can carry a token.
      safeUrl: parsedUrl.origin,
      method: oneOf(env, "HTTP_METHOD", ["post", "put", "patch"], "post").toUpperCase(),
      headers: headers(env.HTTP_HEADERS),
      // Cloudflare and some WAFs refuse unnamed clients (403, error 1010); the sink always names itself.
      userAgent: (env.HTTP_USER_AGENT || "").trim() || `condense-http-sink/${version}`,
      timeoutMs: int(env, "HTTP_TIMEOUT_MS", 10000, 100),
      compress: oneOf(env, "HTTP_COMPRESS", ["none", "gzip"], "none"),
      // Webhook-style signature over the timestamp, the idempotency key and the bytes sent (scheme in src/sign.js).
      hmacSecret: env.HMAC_SECRET || "",
      signatureHeader: headerName(env, "SIGNATURE_HEADER", "x-signature"),
      // Same records -> same key, so an endpoint can drop the copies that at-least-once delivery may send.
      idempotencyHeader: headerName(env, "IDEMPOTENCY_HEADER", "idempotency-key"),
      oauth2: oauth2(env),
    },
    sink: {
      bodyFormat: oneOf(env, "BODY_FORMAT", BODY_FORMATS, "ndjson"),
      payload: oneOf(env, "PAYLOAD", PAYLOADS, "value"),
      batchSize,
      batchMaxBytes: int(env, "BATCH_MAX_BYTES", 900000, 0),
      retries: int(env, "RETRIES", 5, 1),
      retryBackoffMs: int(env, "RETRY_BACKOFF_MS", 1000, 0),
      rejectStatuses: statuses(env.REJECT_STATUSES),
      onReject: oneOf(env, "ON_REJECT", ON_REJECT, "drop"),
      // With NATS a dead letter goes to its own subject plus ".dlq"; the name here is what the log line shows.
      dlqTopic: source === "nats" ? (bool(env, "DLQ_ENABLED") ? "<subject>.dlq" : "") : (env.DLQ_TOPIC || "").trim(),
      retryAfterMaxMs: int(env, "RETRY_AFTER_MAX_MS", 60000, 0),
      // How long start-up waits for Kafka and the topics before exiting with code 1; 0 = wait for ever.
      startupTimeoutMs: int(env, "STARTUP_TIMEOUT_S", 600, 0) * 1000,
    },
    metrics: {
      port: int(env, "METRICS_PORT", 0, 0),
      host: (env.METRICS_HOST || "0.0.0.0").trim(),
    },
  };
  if (!FIELD_VALUE.test(trimHttp(cfg.http.userAgent))) {
    throw new ConfigError("HTTP_USER_AGENT is not a valid header value (control characters, or beyond Latin-1)");
  }
  if (cfg.http.hmacSecret && !cfg.http.signatureHeader) {
    throw new ConfigError("HMAC_SECRET is set but SIGNATURE_HEADER is none: requests would be signed into no header");
  }
  if (cfg.http.oauth2 && "authorization" in cfg.http.headers) {
    throw new ConfigError("HTTP_HEADERS cannot set Authorization when OAUTH2_TOKEN_URL is set");
  }
  for (const own of [cfg.http.signatureHeader, cfg.http.idempotencyHeader]) {
    if (own && own in cfg.http.headers) throw new ConfigError(`HTTP_HEADERS cannot set "${own}": the connector sets it`);
  }
  return cfg;
}
