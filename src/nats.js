// NATS JetStream as the source: one durable pull consumer, every message acknowledged only after the endpoint answered
// 2xx (at-least-once delivery). The pieces without a network in them (Inbox, covers, toMessage, dlqHeaders) are tested
// in test/nats.test.js; the rest is driven end to end against a real server in test/e2e-nats.mjs.
import { readFileSync } from "node:fs";
import { sendChunk, chunks, recordBytes, DeliveryError, RejectedError, StoppingError } from "./sink.js";
import { waiter } from "./wait.js";

export const DLQ_SUFFIX = ".dlq";

// A dead letter that could not be stored: the record stays in the stream and is tried again.
export class DlqError extends Error {}

// One subject that a pattern matches, to ask the server which stream would capture it.
export const sampleSubject = (pattern) => pattern.split(".").map((t) => (t === "*" || t === ">" ? "x" : t)).join(".");

// Does a stream subject (may hold wildcards) capture everything `wanted` (may hold wildcards too) can match?
export function covers(streamSubject, wanted) {
  const s = streamSubject.split(".");
  const w = wanted.split(".");
  for (let i = 0; i < s.length; i++) {
    if (s[i] === ">") return i < w.length; // ">" needs at least one more token
    if (i >= w.length) return false;
    if (s[i] === "*") {
      if (w[i] === ">") return false;
      continue;
    }
    if (s[i] !== w[i]) return false;
  }
  return s.length === w.length;
}

// What the sink needs to know about where a record came from (see kafkaOrigin in sink.js). A request's `source` is
// stream/first-last stream sequence; its idempotency key is derived from the same three values.
export function natsOrigin(stream) {
  return {
    label: stream,
    header: "x-nats-source",
    meta: (message) => ({
      stream,
      subject: message.subject,
      sequence: message.seq,
      timestamp: message.timestamp,
      headers: message.headers,
    }),
    source: (first, last) => `${stream}/${first}-${last}`,
    key: (first, last) => `${stream}-${first}-${last}`,
  };
}

// A JetStream message in the shape the sink works with. `js` is the message to acknowledge; it is replaced when the
// server delivers the same message again, so the newest delivery is the one acknowledged.
export function toMessage(js) {
  const headers = {};
  if (js.headers) {
    for (const [name, values] of js.headers) headers[name] = values.length === 1 ? values[0] : [...values];
  }
  const data = js.data;
  return {
    js,
    seq: js.seq,
    subject: js.subject,
    key: null,
    value: Buffer.from(data.buffer, data.byteOffset, data.byteLength),
    headers,
    offset: String(js.seq),
    timestamp: String(js.timestampNanos / 1000000n),
  };
}

// Headers of a dead letter: the original's own headers except "Nats-*" (the server acts on those when a message is
// published), plus where it came from and why it was refused. Same names as the Condense NATS connectors use.
export function dlqHeaders(message, stream, consumer, status) {
  const out = [];
  for (const [name, value] of Object.entries(message.headers)) {
    if (name.toLowerCase().startsWith("nats-")) continue;
    for (const v of Array.isArray(value) ? value : [value]) out.push([name, v]);
  }
  out.push(
    ["Dlq-Original-Subject", message.subject],
    ["Dlq-Original-Stream", stream],
    ["Dlq-Original-Stream-Sequence", String(message.seq)],
    ["Dlq-Original-Consumer", consumer],
    ["Dlq-Original-Timestamp", new Date(Number(message.timestamp)).toISOString()],
    ["Dlq-Delivery-Attempts", String(message.js?.info?.deliveryCount ?? 1)],
    ["Dlq-Failure-Reason", `endpoint refused the record with HTTP ${status}`],
  );
  return out;
}

// Messages the server has handed over and that are not finished with yet, in arrival order.
//   push()  waits while `cap` messages are queued (a second bound; the consumer's MAX_ACK_PENDING is the first);
//   take()  waits for the first message, then returns up to `max` of what is queued;
//   done()  forgets a message once it was acknowledged or terminated.
// JetStream delivers a message again when its acknowledgement did not arrive in time. A copy of a message that is
// still in hand replaces its `js` (nothing is sent twice); a copy of one that is already done is acknowledged again
// and dropped. Only exact sequences are remembered: a redelivered message can be OLDER than one already done.
export class Inbox {
  #queue = [];
  #inHand = new Map(); // stream sequence -> message
  #done = new Set(); // sequences finished with, oldest first, at most `remember`
  #waiters = [];
  #room = [];
  #closed = false;

  #held = null; // messages kept back until release(), see hold()

  constructor(cap, remember = 100000) {
    this.cap = cap;
    this.remember = remember;
  }

  // From now until release(), pushed messages are kept in hand but not handed over. Used at start while messages a
  // previous run left unacknowledged are on their way back: JetStream gives no order between those and newer ones.
  hold() {
    this.#held = [];
  }

  // Hands over everything held, in stream order.
  release() {
    if (!this.#held) return 0;
    const held = this.#held.sort((a, b) => a.seq - b.seq);
    this.#held = null;
    this.#queue.push(...held);
    this.#waiters.splice(0).forEach((wake) => wake());
    return held.length;
  }

  async push(message) {
    if (this.#done.has(message.seq)) {
      message.js.ack();
      return "done";
    }
    const known = this.#inHand.get(message.seq);
    if (known) {
      known.js = message.js;
      return "in-hand";
    }
    if (this.#held) {
      this.#inHand.set(message.seq, message);
      this.#held.push(message);
      return "held";
    }
    while (this.#queue.length >= this.cap && !this.#closed) await new Promise((resolve) => this.#room.push(resolve));
    if (this.#closed) return "closed";
    this.#inHand.set(message.seq, message);
    this.#queue.push(message);
    this.#waiters.splice(0).forEach((wake) => wake());
    return "queued";
  }

  async take(max, lingerMs = 0) {
    while (!this.#queue.length && !this.#closed) await new Promise((resolve) => this.#waiters.push(resolve));
    if (this.#closed) return null;
    if (lingerMs > 0 && this.#queue.length < max) {
      const until = Date.now() + lingerMs;
      while (this.#queue.length < max && !this.#closed && Date.now() < until) {
        await new Promise((resolve) => {
          const timer = setTimeout(resolve, until - Date.now());
          this.#waiters.push(() => (clearTimeout(timer), resolve()));
        });
      }
      if (this.#closed) return null;
    }
    const out = this.#queue.splice(0, max);
    this.#room.splice(0).forEach((wake) => wake());
    return out;
  }

  done(message) {
    this.#inHand.delete(message.seq);
    this.#done.add(message.seq);
    if (this.#done.size > this.remember) this.#done.delete(this.#done.values().next().value);
  }

  // Everything not finished with: queued, or being sent right now.
  inHand() {
    return [...this.#inHand.values()];
  }

  close() {
    this.#closed = true;
    this.#waiters.splice(0).forEach((wake) => wake());
    this.#room.splice(0).forEach((wake) => wake());
  }
}

// Connection options for @nats-io/transport-node from the validated settings.
export function connectOptions(nats, authenticators) {
  const { auth } = nats;
  const seed = (s) => new TextEncoder().encode(s);
  let authenticator;
  if (auth.mechanism === "JWT_NKEY_FILE") {
    authenticator = authenticators.credsAuthenticator(auth.credsFile ? readFileSync(auth.credsFile) : seed(auth.creds));
  } else if (auth.mechanism === "JWT_NKEY") {
    authenticator = authenticators.jwtAuthenticator(auth.jwt, seed(auth.nkey));
  } else if (auth.mechanism === "NKEY") {
    authenticator = authenticators.nkeyAuthenticator(seed(auth.seed));
  } else if (auth.mechanism === "TOKEN") {
    authenticator = authenticators.tokenAuthenticator(auth.token);
  } else if (auth.mechanism === "USERNAME_PASSWORD") {
    authenticator = authenticators.usernamePasswordAuthenticator(auth.username, auth.password);
  }
  const tls = nats.tls
    ? { ...(nats.tls.ca ? { ca: nats.tls.ca } : {}), ...(nats.tls.cert ? { cert: nats.tls.cert, key: nats.tls.key } : {}) }
    : undefined;
  return {
    servers: nats.servers,
    name: nats.name,
    ...(authenticator ? { authenticator } : {}),
    ...(tls ? { tls } : {}),
    maxReconnectAttempts: -1, // a broker restart is waited out, like an endpoint outage
    reconnectTimeWait: 2000,
  };
}

// Errors that waiting will not fix: they need a person (credentials, permissions).
// ("Authentication Timeout" is the server being slow to finish a handshake, not a refusal.)
const permanent = (err) => {
  const text = `${err?.name} ${err?.message}`;
  return !/authentication timeout/i.test(text) && /authorization|authentication|permission|invalid (jwt|nkey|credentials|seed)|nkeys|unable to parse credentials/i.test(text);
};

// The pattern the dead letters of a subject pattern fall under: its own subjects plus ".dlq"; for a pattern ending in
// ">" that is the pattern itself (orders.created.dlq is matched by orders.>).
export const deadLetterPattern = (pattern) => (pattern.endsWith(">") ? pattern : `${pattern}${DLQ_SUFFIX}`);

export async function runNats({ cfg, log, metrics, post, stopping, totals, onStop }) {
  const { connect, credsAuthenticator, jwtAuthenticator, nkeyAuthenticator, tokenAuthenticator, usernamePasswordAuthenticator, headers, nanos } =
    await import("@nats-io/transport-node");
  const { jetstream, jetstreamManager, AckPolicy, JetStreamApiError } = await import("@nats-io/jetstream");
  const { nats, sink } = cfg;
  const origin = natsOrigin(nats.stream);

  // Retries a start-up step while NATS or the stream is not there yet, up to STARTUP_TIMEOUT_S in total.
  const startedAt = Date.now();
  // `final(err)`: errors of this step that waiting cannot fix either.
  async function untilReady(what, fn, final = () => false) {
    for (;;) {
      try {
        return await fn();
      } catch (err) {
        if (stopping.signal.aborted) throw err;
        if (final(err)) throw new Error(`${what}: ${err.message}`);
        if (permanent(err)) throw new Error(`${what}: ${err.message} (fix NATS_AUTH_MECHANISM, its credentials or the user's permissions)`);
        const limit = sink.startupTimeoutMs;
        if (limit && Date.now() - startedAt > limit) throw new Error(`${what}: still failing after ${limit / 1000} s: ${err.message}`);
        log(`waiting for ${what}: ${err.message}; retrying in 5 s`);
        await new Promise((r) => setTimeout(r, 5000));
      }
    }
  }

  const options = connectOptions(nats, { credsAuthenticator, jwtAuthenticator, nkeyAuthenticator, tokenAuthenticator, usernamePasswordAuthenticator });
  const nc = await untilReady(`NATS at ${nats.servers.join(", ")}`, () => connect(options));
  const jsm = await untilReady("JetStream", () => jetstreamManager(nc));
  const js = jetstream(nc);

  // The stream belongs to someone else: it is looked up, never created or changed.
  const stream = await untilReady(`stream ${nats.stream}`, () => jsm.streams.info(nats.stream));
  const uncovered = nats.subjects.filter((wanted) => !(stream.config.subjects || []).some((s) => covers(s, wanted)));
  if (uncovered.length) {
    throw new Error(`stream ${nats.stream} (subjects ${(stream.config.subjects || []).join(", ")}) does not capture ${uncovered.join(", ")}: fix STREAM_SUBJECTS or the stream`);
  }

  // What the JetStream API refuses (a setting the server does not accept) is final; only "temporarily unavailable"
  // (10008), timeouts and a server that is not there yet are waited out.
  const refused = (err) => err instanceof JetStreamApiError && err.code !== 10008;

  // A dead letter is only safe in a stream that keeps it: one that captures <subject>.dlq and has limits retention.
  // (In a work-queue or interest stream the acknowledgement that keeps this connector from sending its own dead letters
  // again would delete them.) Checked now, not when the first bad record arrives.
  if (nats.dlq) {
    for (const wantedSubject of nats.subjects) {
      const dead = deadLetterPattern(wantedSubject);
      const sample = `${sampleSubject(wantedSubject)}${DLQ_SUFFIX}`;
      const name = await untilReady(`the stream of ${sample}`, () => jsm.streams.find(sample).catch((err) => (err?.name === "StreamNotFoundError" ? null : Promise.reject(err))), refused);
      if (!name) {
        throw new Error(`DLQ_ENABLED: no stream captures ${sample}, where a dead letter of ${wantedSubject} would go. Add "${dead}" to a stream with limits retention.`);
      }
      const config = name === nats.stream ? stream.config : (await untilReady(`stream ${name}`, () => jsm.streams.info(name), refused)).config;
      if (!(config.subjects || []).some((subject) => covers(subject, dead))) {
        throw new Error(`DLQ_ENABLED: stream ${name} (subjects ${(config.subjects || []).join(", ")}) does not capture every dead letter of ${wantedSubject}. Add "${dead}" to it.`);
      }
      if (config.retention !== "limits") {
        throw new Error(`DLQ_ENABLED: stream ${name} would hold the dead letters of ${wantedSubject} but has ${config.retention} retention, which deletes them. Dead letters need a stream with limits retention.`);
      }
    }
  }

  // The durable consumer is the connector's own: created when missing, its settings brought up to date otherwise.
  // max_deliver stays unlimited: a message is given up on by the connector (HTTP 400/422), never by a redelivery count.
  const filter = nats.subjects.length === 1 ? { filter_subject: nats.subjects[0] } : { filter_subjects: nats.subjects };
  const wanted = { ack_wait: nanos(nats.ackWaitMs), max_ack_pending: nats.maxAckPending, max_deliver: -1, ...filter };
  const existing = await untilReady(`consumer ${nats.consumer}`, () =>
    jsm.consumers.info(nats.stream, nats.consumer).catch((err) => {
      if (/not found/i.test(err.message)) return null;
      throw err;
    }),
    refused,
  );
  if (!existing) {
    await untilReady(`consumer ${nats.consumer}`, () =>
      jsm.consumers.add(nats.stream, { durable_name: nats.consumer, ack_policy: AckPolicy.Explicit, deliver_policy: nats.deliverPolicy, ...wanted }),
      refused,
    );
    log(`created durable consumer ${nats.consumer} on ${nats.stream} (deliver policy ${nats.deliverPolicy})`);
  } else {
    if (existing.config.ack_policy !== AckPolicy.Explicit) {
      throw new Error(`consumer ${nats.consumer} exists with ack policy "${existing.config.ack_policy}"; this connector needs "explicit". Use another CONSUMER_NAME.`);
    }
    if (existing.config.deliver_subject) throw new Error(`consumer ${nats.consumer} is a push consumer; this connector needs a pull consumer. Use another CONSUMER_NAME.`);
    await untilReady(`consumer ${nats.consumer}`, () => jsm.consumers.update(nats.stream, nats.consumer, wanted), refused);
    log(`using durable consumer ${nats.consumer} on ${nats.stream}; it continues where it stopped (${existing.num_pending} waiting, ${existing.num_ack_pending} unacknowledged)`);
  }
  const consumer = await js.consumers.get(nats.stream, nats.consumer);
  // Messages a previous run was handed and did not acknowledge come back when their ACK_WAIT runs out (a moment after a
  // clean stop, which hands them back). Until they are all here, newer messages wait, so the order is kept.
  const owed = existing ? { count: existing.num_ack_pending, upTo: existing.delivered.stream_seq } : { count: 0, upTo: 0 };

  // The reader takes every message the server hands over at once, so each one is known here: kept alive while it waits
  // and handed back on shutdown. What bounds the memory is the consumer's MAX_ACK_PENDING: the server stops delivering
  // when that many messages are unacknowledged.
  const inbox = new Inbox(nats.maxAckPending);
  let skipped = 0;
  // abort_on_missing_resource: a deleted consumer or stream ends the iterator (and with it the connector) instead of
  // being retried for ever behind a healthy-looking /healthz.
  const messages = await consumer.consume({ max_messages: sink.batchSize, expires: 30000, abort_on_missing_resource: true });
  metrics.up = true;
  log(`sending ${nats.stream} (${nats.subjects.join(", ")}) to ${cfg.http.method} ${cfg.http.safeUrl} as ${sink.bodyFormat}, batch ${sink.batchSize}`);

  // While a message waits for the endpoint, the server is told it is still being worked on, three times per ACK_WAIT,
  // so a long outage does not turn into a flood of redeliveries.
  const working = setInterval(() => {
    for (const m of inbox.inHand()) m.js.working();
  }, Math.max(250, Math.floor(nats.ackWaitMs / 3)));
  const report = setInterval(() => log(`delivered ${totals.delivered}, rejected ${totals.rejected}`), 30000);
  report.unref();

  (async () => {
    for await (const s of nc.status()) {
      if (s.type === "disconnect") {
        metrics.up = false;
        log("NATS connection lost; reconnecting");
      } else if (s.type === "reconnect") {
        metrics.up = true;
        log("NATS connection is back");
      }
    }
  })().catch(() => undefined);

  // Reader: moves messages from the server into the inbox.
  let release = null;
  if (owed.count > 0) {
    inbox.hold();
    log(`${owed.count} message(s) of a previous run are unacknowledged; waiting for the server to hand them back (at most ACK_WAIT) so they are sent first`);
    const timer = setTimeout(() => release("ACK_WAIT passed"), nats.ackWaitMs + 5000);
    release = (why) => {
      clearTimeout(timer);
      release = null;
      const n = inbox.release();
      log(`${why}: sending ${n} message(s) in stream order`);
    };
  }
  const reader = (async () => {
    for await (const m of messages) {
      // A dead letter this connector wrote itself comes back when the consumer's subjects capture it (orders.> also
      // captures orders.created.dlq). Sending it again would only dead-letter it again, for ever.
      if (nats.dlq && m.subject.endsWith(DLQ_SUFFIX)) {
        m.ack();
        if (skipped++ === 0) log(`subjects ending in ${DLQ_SUFFIX} are dead letters and are not sent to the endpoint`);
        if (release && m.seq <= owed.upTo && --owed.count <= 0) release("all of them are back");
        continue;
      }
      const pushed = await inbox.push(toMessage(m));
      if (pushed === "closed") return;
      if (release && pushed === "held" && m.seq <= owed.upTo && --owed.count <= 0) release("all of them are back");
    }
    if (!stopping.signal.aborted) throw new Error(`consumer ${nats.consumer} stopped delivering (the connection was closed, or the consumer or its stream is gone)`);
  })();

  async function toDlq(batch, status) {
    for (const m of batch) {
      const h = headers();
      for (const [name, value] of dlqHeaders(m, nats.stream, nats.consumer, status)) h.append(name, value);
      // The stream's answer is waited for: only a stored dead letter lets the original be terminated. The message id
      // makes a second try (after a lost answer) land on the first copy.
      await js.publish(`${m.subject}${DLQ_SUFFIX}`, m.value, { headers: h, msgID: `dlq-${nats.stream}-${m.seq}`, timeout: 10000 }).catch((err) => {
        throw new DlqError(`${m.subject}${DLQ_SUFFIX}: ${err.message}`);
      });
    }
  }

  const finish = (batch, outcome) => {
    const n = batch.length;
    totals[outcome] += n;
    metrics.records(nats.stream, outcome === "delivered" ? n : 0, outcome === "rejected" ? n : 0);
    for (const m of batch) {
      if (outcome === "delivered") m.js.ack();
      else m.js.term(`refused by the endpoint`);
      inbox.done(m);
      m.finished = true;
    }
  };

  const sleep = waiter(stopping.signal, async () => {});
  const measure = (m) => recordBytes(m, null, null, sink, origin);
  const sender = (async () => {
    for (;;) {
      const batch = await inbox.take(sink.batchSize, nats.batchMaxWaitMs);
      if (!batch || stopping.signal.aborted) return;
      for (const chunk of chunks(batch, sink.batchSize, sink.batchMaxBytes, measure)) {
        // An endpoint that keeps failing is tried again with the same records, in the same order, until it answers:
        // nothing is acknowledged, nothing newer overtakes them.
        for (;;) {
          const todo = chunk.filter((m) => !m.finished);
          if (!todo.length) break;
          try {
            await sendChunk({ messages: todo, origin, sink, post, sleep, toDlq, log, beat: async () => {}, onDone: finish });
            break;
          } catch (err) {
            if (err instanceof StoppingError || stopping.signal.aborted) return;
            if (err instanceof RejectedError) {
              // ON_REJECT=stop: what was delivered is acknowledged, the bad record is not; exit so the failure is visible.
              await nc.flush().catch(() => undefined);
              log(`${err.message}; ON_REJECT=stop, exiting. Fix the record or the endpoint, or set ON_REJECT=drop.`);
              process.exit(1);
            }
            // Anything else (an acknowledgement on a closed connection, a bug) ends the connector: the platform
            // restarts it and the server hands the unacknowledged messages out again.
            if (err instanceof DeliveryError) log(`${err.message}; trying again, nothing is acknowledged meanwhile`);
            else if (err instanceof DlqError) log(`dead letter not stored (${err.message}); the record stays in ${nats.stream} and is tried again`);
            else throw err;
            // A pause between rounds even when RETRY_BACKOFF_MS is 0, so a dead endpoint is not hammered.
            try {
              await sleep(Math.max(sink.retryBackoffMs, 1000));
            } catch {
              return; // stopping
            }
          }
        }
      }
      await nc.flush().catch(() => undefined); // acknowledgements leave before the next batch is taken
    }
  })();

  async function stop() {
    clearInterval(working);
    clearInterval(report);
    inbox.close();
    // First stop asking for messages and let the server know: a message handed back while a request for more is still
    // open would be delivered straight back to this process, which is leaving.
    await messages.close().catch(() => undefined);
    await nc.flush().catch(() => undefined);
    // Then hand back what was not delivered, instead of making the next start wait for ACK_WAIT.
    // (nats-server 2.15 returns them as 2, 3, ..., n, 1; the next start sorts what it is owed, see `owed`.)
    for (const m of inbox.inHand()) {
      try {
        m.js.nak();
      } catch {
        break; // the connection is closed: the server hands them out again after ACK_WAIT
      }
    }
    await nc.drain().catch(() => undefined);
  }

  onStop(stop);
  return { done: Promise.all([reader, sender]) };
}
