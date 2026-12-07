// Turns Kafka messages into HTTP requests and delivers them. Kafka-free and network-free, so the tests can drive it.

export class DeliveryError extends Error {}
export class RejectedError extends Error {
  constructor(message, status) {
    super(message);
    this.status = status;
  }
}

// A record value as JSON text. Valid JSON is passed through as written, so numbers beyond 2^53 or "1.10" reach the
// endpoint unchanged; only line breaks (always whitespace in valid JSON) become spaces so one record stays on one line.
// Anything else (plain text, bytes) becomes a JSON string. A null value (tombstone) is `null`.
function valueJson(buf) {
  if (buf === null || buf === undefined) return { json: "null", text: null };
  const text = Buffer.isBuffer(buf) ? buf.toString("utf8") : String(buf);
  try {
    JSON.parse(text);
    return { json: text.trim().replace(/[\r\n]+/g, " "), text: null };
  } catch {
    return { json: JSON.stringify(text), text };
  }
}

function headersToObject(headers) {
  const out = {};
  for (const [k, v] of Object.entries(headers || {})) {
    out[k] = Buffer.isBuffer(v) ? v.toString("utf8") : v === undefined || v === null ? null : String(v);
  }
  return out;
}

// One Kafka message as JSON text for the request body. `text` is set when the value was not JSON (used by `single`).
export function encodeMessage(message, topic, partition, payload) {
  const value = valueJson(message.value);
  if (payload === "value") return value;
  const meta = {
    topic,
    partition,
    offset: message.offset,
    timestamp: message.timestamp,
    key: message.key === null || message.key === undefined ? null : message.key.toString("utf8"),
    headers: headersToObject(message.headers),
  };
  return { json: `${JSON.stringify(meta).slice(0, -1)},"value":${value.json}}`, text: null };
}

// Request bodies for one chunk of messages. Each entry carries the messages it covers, so a rejected body can go to the DLQ.
export function buildRequests(messages, topic, partition, sink) {
  const items = messages.map((m) => encodeMessage(m, topic, partition, sink.payload));
  if (sink.bodyFormat === "single") {
    return items.map((item, i) => ({
      body: item.text ?? item.json,
      contentType: item.text === null ? "application/json" : "text/plain; charset=utf-8",
      messages: [messages[i]],
    }));
  }
  if (sink.bodyFormat === "json-array") {
    return [{ body: `[${items.map((i) => i.json).join(",")}]`, contentType: "application/json", messages }];
  }
  // ndjson: one JSON value per line. Strings are JSON-quoted so a value with a newline cannot split into two records.
  return [{ body: items.map((i) => i.json).join("\n") + "\n", contentType: "application/x-ndjson", messages }];
}

export function isRetryable(status) {
  return status === 0 || status === 408 || status === 429 || status >= 500;
}

// Posts one request. 2xx = done. Network errors, 408, 429 and 5xx are retried with exponential backoff, then DeliveryError
// (the caller does not commit, so the messages come back after a restart). Any other status = RejectedError: the request
// itself is wrong, and retrying it would block the partition forever.
export async function deliver(post, request, { retries, retryBackoffMs }, sleep, topic, partition) {
  let last = 0;
  for (let attempt = 1; attempt <= retries; attempt++) {
    last = await post(request);
    if (last >= 200 && last < 300) return last;
    if (!isRetryable(last)) {
      throw new RejectedError(`${topic}[${partition}] request with ${request.messages.length} message(s) refused with HTTP ${last}`, last);
    }
    if (attempt < retries) await sleep(retryBackoffMs * 2 ** (attempt - 1));
  }
  throw new DeliveryError(`${topic}[${partition}] endpoint still failing after ${retries} tries (last status ${last || "network error"})`);
}

// Delivers one chunk. Returns {delivered, rejected} message counts. ON_REJECT=stop rethrows the rejection.
export async function sendChunk({ messages, topic, partition, sink, post, sleep, toDlq, log }) {
  let delivered = 0;
  let rejected = 0;
  for (const request of buildRequests(messages, topic, partition, sink)) {
    try {
      await deliver(post, request, sink, sleep, topic, partition);
      delivered += request.messages.length;
    } catch (err) {
      if (!(err instanceof RejectedError) || sink.onReject === "stop") throw err;
      rejected += request.messages.length;
      log(`${err.message}; dropped${sink.dlqTopic ? `, copied to ${sink.dlqTopic}` : ""}`);
      if (sink.dlqTopic) await toDlq(request.messages, err.status, topic, partition);
    }
  }
  return { delivered, rejected };
}

export function* chunks(messages, size) {
  for (let i = 0; i < messages.length; i += size) yield messages.slice(i, i + size);
}
