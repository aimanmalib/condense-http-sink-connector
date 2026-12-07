// HTTP client for the sink. Resolves to {status, retryAfterMs, ms, attempts}; status 0 means the request never got an
// answer (DNS, refused, timeout, shutdown) and the reason is logged. `attempts` = one {status, ms} per HTTP request sent
// (two when an OAuth token was refreshed after a 401; none when only the token request failed), for the metrics. Redirects are not followed: fetch would turn a
// redirected POST into a GET without the body, and a 200 to that GET would count as delivered.
import { gzipSync } from "node:zlib";
import { sign } from "./sign.js";
import { TokenSource, TokenError } from "./oauth.js";

// Retry-After is either seconds or an HTTP date.
export function retryAfterMs(value, now = Date.now()) {
  if (!value) return 0;
  const s = Number(value);
  if (Number.isFinite(s) && s >= 0) return Math.round(s * 1000);
  const at = Date.parse(value);
  return Number.isNaN(at) ? 0 : Math.max(0, at - now);
}

// Headers for one request. `sent` = the body bytes as they go over the wire (signed as such).
export function requestHeaders(http, request, sent, now = Date.now()) {
  const h = { ...http.headers, "content-type": request.contentType, "user-agent": http.userAgent };
  if (request.source) h[request.sourceHeader || "x-kafka-source"] = request.source;
  const key = http.idempotencyHeader && request.key ? request.key : "";
  if (key) h[http.idempotencyHeader] = key;
  if (http.hmacSecret) h[http.signatureHeader] = sign(http.hmacSecret, sent, key, now);
  if (http.compress === "gzip") h["content-encoding"] = "gzip";
  return h;
}

export function httpPoster(http, fetchImpl = globalThis.fetch, stopSignal = undefined, log = () => {}) {
  const tokens = http.oauth2 ? new TokenSource(http.oauth2, fetchImpl, { timeoutMs: http.timeoutMs, stopSignal }) : null;
  return async function post(request) {
    const signals = [AbortSignal.timeout(http.timeoutMs)];
    if (stopSignal) signals.push(stopSignal);
    const signal = AbortSignal.any(signals);
    const started = performance.now();
    const attempts = [];
    const sent = http.compress === "gzip" ? gzipSync(request.body) : Buffer.from(request.body);
    const send = async (failedToken) => {
      const headers = requestHeaders(http, request, sent);
      let token;
      if (tokens) {
        token = await tokens.get({ failed: failedToken });
        headers.authorization = `Bearer ${token}`;
      }
      // Every HTTP request actually sent is recorded once, answered or not; a failed token fetch sends nothing.
      const t0 = performance.now();
      let status = 0;
      try {
        const res = await fetchImpl(http.url, { method: http.method, headers, body: sent, redirect: "manual", signal });
        status = res.status;
        await res.arrayBuffer().catch(() => undefined); // drain so the connection can be reused
        return { res, token };
      } finally {
        attempts.push({ status, ms: performance.now() - t0 });
      }
    };
    try {
      let { res, token } = await send(undefined);
      // An expired or revoked token: fetch a new one (once, shared by all partitions) and try again before counting the
      // 401 as an endpoint problem.
      if (tokens && res.status === 401) ({ res } = await send(token));
      return { status: res.status, retryAfterMs: retryAfterMs(res.headers.get("retry-after")), ms: performance.now() - started, attempts };
    } catch (err) {
      if (!stopSignal?.aborted) {
        // A TypeError without a cause is fetch refusing the request itself, and its message quotes the header value it refused.
        const why =
          err instanceof TokenError
            ? err.message
            : err.cause
              ? `${err.name}: ${err.cause.code || err.cause.message}`
              : err.name === "TypeError"
                ? "TypeError: fetch refused to build the request"
                : `${err.name}: ${err.message}`;
        log(`request to ${http.safeUrl} got no answer (${why})`);
      }
      return { status: 0, retryAfterMs: 0, ms: performance.now() - started, attempts };
    }
  };
}
