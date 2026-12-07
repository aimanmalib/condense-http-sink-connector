// Webhook-style request signature, in the scheme Stripe and others use:
//   <header>: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>
// The body is the uncompressed request body. A receiver recomputes the HMAC over the raw body it received (after
// undoing any gzip), compares in constant time and rejects old timestamps to stop replays. See verify() below.
import { createHmac, timingSafeEqual } from "node:crypto";

export function sign(secret, body, now = Date.now()) {
  const t = Math.floor(now / 1000);
  const v1 = createHmac("sha256", secret).update(`${t}.${body}`).digest("hex");
  return `t=${t},v1=${v1}`;
}

// Reference verifier for receivers (also used by the tests and the quickstart receiver).
export function verify(secret, body, header, { toleranceS = 300, now = Date.now() } = {}) {
  const parts = Object.fromEntries(
    String(header || "")
      .split(",")
      .map((p) => p.split("=", 2))
      .filter((p) => p.length === 2),
  );
  const t = Number(parts.t);
  if (!Number.isInteger(t) || !parts.v1) return false;
  if (Math.abs(Math.floor(now / 1000) - t) > toleranceS) return false;
  const expected = Buffer.from(createHmac("sha256", secret).update(`${t}.${body}`).digest("hex"));
  const given = Buffer.from(parts.v1);
  return expected.length === given.length && timingSafeEqual(expected, given);
}
