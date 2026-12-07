// Webhook-style request signature:
//   <header>: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<idempotency key>." + <body bytes as sent>)>
// The signed bytes are the request body exactly as it goes over the wire (gzip bytes when HTTP_COMPRESS=gzip), so a
// receiver checks the signature BEFORE decompressing anything from an unknown sender. The idempotency key is signed too
// (empty when IDEMPOTENCY_HEADER=none), so a captured body cannot be replayed under a new key. Receivers reject old `t`.
import { createHmac, timingSafeEqual } from "node:crypto";

function mac(secret, t, key, body) {
  return createHmac("sha256", secret).update(`${t}.${key || ""}.`).update(body).digest("hex");
}

export function sign(secret, body, key = "", now = Date.now()) {
  const t = Math.floor(now / 1000);
  return `t=${t},v1=${mac(secret, t, key, body)}`;
}

// Reference verifier for receivers (also used by the tests and the quickstart receiver).
// `body` = the raw request bytes (Buffer or string), `key` = the idempotency header the request carried ("" when absent).
export function verify(secret, body, header, { key = "", toleranceS = 300, now = Date.now() } = {}) {
  if (typeof header !== "string" || !header) return false;
  const parts = {};
  for (const p of header.split(",")) {
    const i = p.indexOf("=");
    if (i > 0) parts[p.slice(0, i).trim()] = p.slice(i + 1).trim();
  }
  const t = Number(parts.t);
  if (!Number.isInteger(t) || !/^[0-9a-f]{64}$/.test(parts.v1 || "")) return false;
  if (Math.abs(Math.floor(now / 1000) - t) > toleranceS) return false;
  return timingSafeEqual(Buffer.from(mac(secret, t, key, body)), Buffer.from(parts.v1));
}
