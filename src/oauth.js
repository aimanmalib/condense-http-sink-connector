// OAuth 2.0 client-credentials tokens for the sink. A token is fetched on first use, cached until 60 s before it
// expires, and fetched again when the endpoint answers 401 (see http.js). The secret and the token are never logged.

export class TokenError extends Error {
  name = "TokenError";
}

export class TokenSource {
  constructor(cfg, fetchImpl = globalThis.fetch, now = () => Date.now()) {
    this.cfg = cfg;
    this.fetch = fetchImpl;
    this.now = now;
    this.token = null;
    this.expires = 0;
    this.pending = null;
  }

  async get({ force = false, signal } = {}) {
    if (!force && this.token && this.now() < this.expires) return this.token;
    // One request at a time: partitions sending in parallel share the same refresh.
    this.pending ??= this.#fetch(signal).finally(() => (this.pending = null));
    return this.pending;
  }

  async #fetch(signal) {
    const { tokenUrl, clientId, clientSecret, scope, audience, authMethod } = this.cfg;
    const form = new URLSearchParams({ grant_type: "client_credentials" });
    if (scope) form.set("scope", scope);
    if (audience) form.set("audience", audience);
    const headers = { "content-type": "application/x-www-form-urlencoded", accept: "application/json" };
    if (authMethod === "basic") {
      const enc = (v) => encodeURIComponent(v); // RFC 6749 §2.3.1: form-encode before base64
      headers.authorization = `Basic ${Buffer.from(`${enc(clientId)}:${enc(clientSecret)}`).toString("base64")}`;
    } else {
      form.set("client_id", clientId);
      form.set("client_secret", clientSecret);
    }
    const res = await this.fetch(tokenUrl, { method: "POST", headers, body: form, redirect: "manual", signal });
    const body = await res.json().catch(() => ({}));
    if (!res.ok || typeof body.access_token !== "string") {
      throw new TokenError(`token endpoint answered HTTP ${res.status}${body.error ? ` (${body.error})` : ""}`);
    }
    const ttl = Number(body.expires_in) > 0 ? Number(body.expires_in) * 1000 : 300000;
    this.token = body.access_token;
    this.expires = this.now() + Math.max(0, ttl - 60000);
    return this.token;
  }
}
