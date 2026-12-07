// HTTP client for the sink. Returns the status code, or 0 when the request never got an answer (DNS, refused, timeout,
// shutdown). Redirects are not followed: fetch would turn a redirected POST into a GET without the body, and a 200 to that
// GET would count as delivered. A 3xx is returned as is and treated as a broken endpoint.

export function httpPoster(http, fetchImpl = globalThis.fetch, stopSignal = undefined) {
  return async function post(request) {
    const signals = [AbortSignal.timeout(http.timeoutMs)];
    if (stopSignal) signals.push(stopSignal);
    try {
      const res = await fetchImpl(http.url, {
        method: http.method,
        headers: { ...http.headers, "content-type": request.contentType, "user-agent": http.userAgent },
        body: request.body,
        redirect: "manual",
        signal: AbortSignal.any(signals),
      });
      await res.arrayBuffer().catch(() => undefined); // drain so the connection can be reused
      return res.status;
    } catch {
      return 0;
    }
  };
}
