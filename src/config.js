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

// RFC 9110 field value: visible ASCII, Latin-1 (obs-text), space and tab. new Headers() lets other control characters
// through, and fetch then refuses every request.
const FIELD_VALUE = /^[\t\x20-\x7e\x80-\xff]*$/;
// fetch strips leading and trailing HTTP whitespace (tab, CR, LF, space) before it checks a value.
const trimHttp = (v) => v.replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "");

// Set by the connector itself; a copy in HTTP_HEADERS would be merged into a broken value or make every request fail.
const RESERVED_HEADERS = ["content-type", "content-length", "content-encoding", "user-agent", "host", "transfer-encoding", "connection", "x-kafka-source"];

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
  const brokers = list(env.KAFKA_BROKERS);
  const topics = list(env.INPUT_TOPICS || env.INPUT_TOPIC || env.KAFKA_TOPIC);
  const url = (env.HTTP_URL || "").trim();
  const missing = [];
  if (!brokers.length) missing.push("KAFKA_BROKERS");
  if (!topics.length) missing.push("INPUT_TOPICS");
  if (!url) missing.push("HTTP_URL");
  if (missing.length) throw new ConfigError(`missing required variable(s): ${missing.join(", ")}`);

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

  const cfg = {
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
      batchSize: int(env, "BATCH_SIZE", 100, 1),
      batchMaxBytes: int(env, "BATCH_MAX_BYTES", 900000, 0),
      retries: int(env, "RETRIES", 5, 1),
      retryBackoffMs: int(env, "RETRY_BACKOFF_MS", 1000, 0),
      rejectStatuses: statuses(env.REJECT_STATUSES),
      onReject: oneOf(env, "ON_REJECT", ON_REJECT, "drop"),
      dlqTopic: (env.DLQ_TOPIC || "").trim(),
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
