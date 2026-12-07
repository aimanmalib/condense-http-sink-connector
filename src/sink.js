// Turns broker messages into HTTP requests and delivers them. Broker-free and network-free, so the tests can drive it.
import { isUtf8 } from "node:buffer";

export class DeliveryError extends Error {}
export class StoppingError extends Error {}
export class RejectedError extends Error {
  constructor(message, status) {
    super(message);
    this.status = status;
  }
}

// Bytes as text when they are valid UTF-8, otherwise base64 (Avro, Protobuf, binary keys), so nothing is lost.
function decode(buf) {
  if (buf === null || buf === undefined) return { text: null, base64: false };
  if (!Buffer.isBuffer(buf)) return { text: String(buf), base64: false };
  return isUtf8(buf) ? { text: buf.toString("utf8"), base64: false } : { text: buf.toString("base64"), base64: true };
}

// A record value as JSON text. Valid JSON is passed through as written, so numbers beyond 2^53 or "1.10" reach the
// endpoint unchanged; only line breaks (always whitespace in valid JSON) become spaces so one record stays on one line.
// Other text becomes a JSON string, binary a base64 JSON string. A null value (tombstone) is `null`.
function valueJson(buf) {
  const { text, base64 } = decode(buf);
  if (text === null) return { json: "null", text: null, base64 };
  if (!base64) {
    try {
      JSON.parse(text);
      return { json: text.trim().replace(/[\r\n]+/g, " "), text: null, base64 };
    } catch {
      // not JSON: falls through to a JSON string
    }
  }
  return { json: JSON.stringify(text), text, base64 };
}

function headerValue(v) {
  if (Array.isArray(v)) return v.map(headerValue);
  if (v === undefined || v === null) return null;
  return Buffer.isBuffer(v) ? decode(v).text : String(v);
}

function headersToObject(headers) {
  const out = {};
  for (const [k, v] of Object.entries(headers || {})) out[k] = headerValue(v);
  return out;
}

// Where records come from. The sink itself only needs four things from a broker: a label for log lines, the envelope
// fields of a record, and the `source` and idempotency `key` of a request. Kafka is the default; src/nats.js has its own.
export function kafkaOrigin(topic, partition) {
  return {
    label: `${topic}[${partition}]`,
    header: "x-kafka-source",
    meta(message) {
      const key = decode(message.key);
      return {
        topic,
        partition,
        offset: message.offset,
        timestamp: message.timestamp,
        key: key.text,
        ...(key.base64 ? { key_encoding: "base64" } : {}),
        headers: headersToObject(message.headers),
      };
    },
    source: (first, last) => `${topic}/${partition}/${first}-${last}`,
    key: (first, last) => `${topic}-${partition}-${first}-${last}`,
  };
}

// One message as JSON text for the request body. `text` is set when the value was not JSON (used by `single`).
export function encodeMessage(message, topic, partition, payload, origin = kafkaOrigin(topic, partition)) {
  const value = valueJson(message.value);
  if (payload === "value") return value;
  const meta = { ...origin.meta(message), ...(value.base64 ? { value_encoding: "base64" } : {}) };
  return { json: `${JSON.stringify(meta).slice(0, -1)},"value":${value.json}}`, text: null };
}

// Request bodies for one chunk of messages. Each entry carries the messages it covers, so a rejected body can be split
// and its records sent to the DLQ.
export function buildRequests(messages, topic, partition, sink, origin = kafkaOrigin(topic, partition)) {
  const items = messages.map((m) => encodeMessage(m, topic, partition, sink.payload, origin));
  if (sink.bodyFormat === "single") {
    return items.map((item, i) =>
      withSource(
        {
          body: item.text ?? item.json,
          contentType: item.text === null || item.text === undefined ? "application/json" : "text/plain; charset=utf-8",
          messages: [messages[i]],
        },
        origin,
      ),
    );
  }
  if (sink.bodyFormat === "json-array") {
    return [withSource({ body: `[${items.map((i) => i.json).join(",")}]`, contentType: "application/json", messages }, origin)];
  }
  // ndjson: one JSON value per line. Strings are JSON-quoted so a value with a newline cannot split into two records.
  return [withSource({ body: items.map((i) => i.json).join("\n") + "\n", contentType: "application/x-ndjson", messages }, origin)];
}

// `source` (for Kafka topic/partition/first-last offset) and the idempotency `key` derived from it: equal keys = the same
// records. `label` names the origin in log lines.
function withSource(request, origin) {
  const first = request.messages[0].offset;
  const last = request.messages[request.messages.length - 1].offset;
  request.source = origin.source(first, last);
  request.sourceHeader = origin.header;
  request.key = origin.key(first, last);
  request.label = origin.label;
  return request;
}

// Posts one request. 2xx = done. A status in `rejectStatuses` (default 400, 422) = RejectedError: this request's records
// are bad. Everything else (no answer, 3xx, 401, 403, 404, 408, 413, 429, 5xx) means the endpoint or its configuration is
// broken, not the records: retried with exponential backoff, then DeliveryError, and nothing is committed.
// `sleep` may throw StoppingError when the connector shuts down.
export async function deliver(post, request, sink, sleep, topic, partition, beat = async () => {}) {
  const label = request.label ?? `${topic}[${partition}]`;
  let last = 0;
  for (let attempt = 1; attempt <= sink.retries; attempt++) {
    const answer = await post(request);
    const { status, retryAfterMs = 0 } = typeof answer === "number" ? { status: answer } : answer;
    last = status;
    await beat();
    if (last >= 200 && last < 300) return last;
    if (sink.rejectStatuses.includes(last)) {
      throw new RejectedError(`${label} request with ${request.messages.length} record(s) refused with HTTP ${last}`, last);
    }
    // Backoff, or the endpoint's Retry-After when it asks for longer (capped by RETRY_AFTER_MAX_MS).
    const backoff = sink.retryBackoffMs * 2 ** (attempt - 1);
    if (attempt < sink.retries) await sleep(Math.max(backoff, Math.min(retryAfterMs, sink.retryAfterMaxMs ?? 60000)));
  }
  throw new DeliveryError(`${label} endpoint still failing after ${sink.retries} tries (last status ${last || "no answer"})`);
}

// Delivers one chunk. Returns {delivered, rejected} record counts. A rejected multi-record request is resent one record
// at a time, so only the bad records are dropped. ON_REJECT=stop rethrows the RejectedError for the caller to stop on.
// `onDone(messages, "delivered" | "rejected")` runs as soon as a request is finished with. Requests finish in offset
// order, so the caller can mark them done in Kafka at once: what was delivered before a stop or a failure is not sent again.
export async function sendChunk({ messages, topic, partition, origin = kafkaOrigin(topic, partition), sink, post, sleep, toDlq, log, beat, onDone = () => {} }) {
  let delivered = 0;
  let rejected = 0;
  const queue = buildRequests(messages, topic, partition, sink, origin);
  while (queue.length) {
    const request = queue.shift();
    let refused = null;
    try {
      await deliver(post, request, sink, sleep, topic, partition, beat);
    } catch (err) {
      if (!(err instanceof RejectedError)) throw err;
      refused = err;
    }
    if (!refused) {
      delivered += request.messages.length;
      onDone(request.messages, "delivered");
      continue;
    }
    if (request.messages.length > 1) {
      log(`${refused.message}; resending its records one by one to find the bad ones`);
      queue.unshift(...request.messages.map((m) => buildRequests([m], topic, partition, sink, origin)[0]));
      continue;
    }
    if (sink.onReject === "stop") throw refused;
    rejected += 1;
    log(`${refused.message}; dropped${sink.dlqTopic ? `, copied to ${sink.dlqTopic}` : ""}`);
    if (sink.dlqTopic) await toDlq(request.messages, refused.status, topic, partition);
    onDone(request.messages, "rejected");
  }
  return { delivered, rejected };
}

// Splits a Kafka batch into requests of at most `size` records and at most `maxBytes` of request body (0 = no byte limit),
// so a batch of large records does not hit the endpoint's body limit (nginx refuses bodies over 1 MiB by default).
// `measure(message)` = the bytes that record adds to the body as it will actually be sent (encoded line + separator);
// see recordBytes(). A single record larger than `maxBytes` still goes alone; the endpoint decides.
export function* chunks(messages, size, maxBytes = 0, measure = (m) => (m.value ? m.value.length : 4) + 1) {
  const frame = 2; // "[" + "]" of a JSON array; ndjson has no frame, so this only makes the limit slightly safer
  let chunk = [];
  let bytes = frame;
  for (const m of messages) {
    const n = maxBytes ? measure(m) : 0;
    if (chunk.length && (chunk.length >= size || (maxBytes && bytes + n > maxBytes))) {
      yield chunk;
      chunk = [];
      bytes = frame;
    }
    chunk.push(m);
    bytes += n;
  }
  if (chunk.length) yield chunk;
}

// Bytes one record adds to a request body: its encoded JSON (base64 growth, escaping and the envelope included) + 1 separator.
// `single` sends plain text as is; ndjson and json-array send its escaped JSON string.
export function recordBytes(message, topic, partition, sink, origin = kafkaOrigin(topic, partition)) {
  const e = encodeMessage(message, topic, partition, sink.payload, origin);
  const sent = sink.bodyFormat === "single" ? (e.text ?? e.json) : e.json;
  return Buffer.byteLength(sent) + 1;
}
