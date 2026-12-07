// HTTP client for the sink. Returns the status code, or 0 when the request never got an answer (DNS, refused, timeout).

export function httpPoster(http, fetchImpl = globalThis.fetch) {
  return async function post(request) {
    try {
      const res = await fetchImpl(http.url, {
        method: http.method,
        headers: { ...http.headers, "Content-Type": request.contentType, "User-Agent": http.userAgent },
        body: request.body,
        signal: AbortSignal.timeout(http.timeoutMs),
      });
      await res.arrayBuffer().catch(() => undefined); // drain so the connection can be reused
      return res.status;
    } catch {
      return 0;
    }
  };
}
