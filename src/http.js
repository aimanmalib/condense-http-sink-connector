// HTTP client for the sink. Resolves to {status, retryAfterMs, ms}; status 0 means the request never got an answer (DNS,
// refused, timeout, shutdown). Redirects are not followed: fetch would turn a redirected POST into a GET without the body,
// and a 200 to that GET would count as delivered. A 3xx is returned as is and treated as a broken endpoint.
import { gzipSync } from "node:zlib";
import { sign } from "./sign.js";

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

export function httpPoster(http, fetchImpl = globalThis.fetch, stopSignal = undefined) {
  return async function post(request) {
    const signals = [AbortSignal.timeout(http.timeoutMs)];
    if (stopSignal) signals.push(stopSignal);
    const started = performance.now();
    try {
      const res = await fetchImpl(http.url, {
        method: http.method,
        headers: requestHeaders(http, request),
        body: http.compress === "gzip" ? gzipSync(request.body) : request.body,
        redirect: "manual",
        signal: AbortSignal.any(signals),
      });
      await res.arrayBuffer().catch(() => undefined); // drain so the connection can be reused
      return { status: res.status, retryAfterMs: retryAfterMs(res.headers.get("retry-after")), ms: performance.now() - started };
    } catch {
      return { status: 0, retryAfterMs: 0, ms: performance.now() - started };
    }
  };
}
