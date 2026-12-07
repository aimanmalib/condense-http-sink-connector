// HTTP client for the sink. Resolves to {status, retryAfterMs, ms}; status 0 means the request never got an answer (DNS,
// refused, timeout, shutdown). Redirects are not followed: fetch would turn a redirected POST into a GET without the body,
// and a 200 to that GET would count as delivered. A 3xx is returned as is and treated as a broken endpoint.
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

export function requestHeaders(http, request, now = Date.now()) {
  const h = { ...http.headers, "content-type": request.contentType, "user-agent": http.userAgent };
  if (request.source) h["x-kafka-source"] = request.source;
  if (http.idempotencyHeader && request.key) h[http.idempotencyHeader] = request.key;
  if (http.hmacSecret) h[http.signatureHeader] = sign(http.hmacSecret, request.body, now);
  if (http.compress === "gzip") h["content-encoding"] = "gzip";
  return h;
}

export function httpPoster(http, fetchImpl = globalThis.fetch, stopSignal = undefined, log = () => {}) {
  const tokens = http.oauth2 ? new TokenSource(http.oauth2, fetchImpl) : null;
  return async function post(request) {
    const signals = [AbortSignal.timeout(http.timeoutMs)];
    if (stopSignal) signals.push(stopSignal);
    const signal = AbortSignal.any(signals);
    const started = performance.now();
    const body = http.compress === "gzip" ? gzipSync(request.body) : request.body;
    const send = async (force) => {
      const headers = requestHeaders(http, request);
      if (tokens) headers.authorization = `Bearer ${await tokens.get({ force, signal })}`;
      const res = await fetchImpl(http.url, { method: http.method, headers, body, redirect: "manual", signal });
      await res.arrayBuffer().catch(() => undefined); // drain so the connection can be reused
      return res;
    };
    try {
      let res = await send(false);
      // An expired or revoked token: fetch a new one and try once more before counting the 401 as an endpoint problem.
      if (tokens && res.status === 401) res = await send(true);
      return { status: res.status, retryAfterMs: retryAfterMs(res.headers.get("retry-after")), ms: performance.now() - started };
    } catch (err) {
      if (err instanceof TokenError) log(err.message);
      return { status: 0, retryAfterMs: 0, ms: performance.now() - started };
    }
  };
}
