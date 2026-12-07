# Changelog

## 0.5.0

Fixes from a third independent review. **The signature scheme changed again**: receivers built for 0.4 must update.

- Corrects two claims made for 0.4.0. (1) "A captured request cannot be replayed under a new key" was not true: the signed text
  `<t>.<key>.<body>` could be split more than one way when the key contained dots (topic names often do), so bytes could be
  moved between key and body. The key is now bound by its SHA-256: `HMAC(t + "." + sha256(key) + "." + body)`. (2) "The Python
  verifier no longer raises" was not true: `"²".isdigit()` is true in Python, so `int(t)` raised. It now accepts only ASCII digits.
  Both cases are now unit tests, and the replay test fails against the 0.4.0 signer.
- `latest` image tag: pre-release tags (`v1.0.0-rc1`) never move it, and `v1.0.0` now sorts above `v1.0.0-rc1`.
- Metrics: a 401 followed by a network error counts as two requests; a failed token request counts as none.
- `ILLEGAL_SASL_STATE` is treated as recoverable again (kafkajs reconnects), so it no longer stops start-up.

## 0.4.0

Fixes from an independent review of 0.2 and 0.3. **The signature scheme changed**: receivers built for 0.2 or 0.3 must update.

- Signatures cover the bytes actually sent (gzip bytes when compressed) and the idempotency key: `HMAC(t + "." + key + "." + body)`.
  Receivers check before inflating, and a captured request cannot be replayed under a new key. The Python verifier in the README
  no longer raises on a missing or malformed header.
- `BATCH_MAX_BYTES` now counts the encoded body (base64 growth, JSON escaping, envelope). Before, bodies of binary or quote-heavy
  records reached 1.2 to 1.8 MB under a 900 kB limit and were refused with 413 for ever.
- `HMAC_SECRET` with `SIGNATURE_HEADER=none` is refused at start; before, no request could be sent and nothing was logged.
  A request that gets no answer now logs why.
- OAuth: tokens that live 60 s or less are cached (refresh at half their life); ten partitions answered 401 for the same token
  cause one refresh; the token request has its own timeout, so one partition's timeout no longer fails the others.
- Start-up stops at once on authentication and authorization errors (including a topic the user may not read, which was waited
  for silently) and gives up after `STARTUP_TIMEOUT_S` (default 600) on anything else.
- `METRICS_HOST`; a metrics port already in use stops start-up with the reason. An OAuth retry after 401 counts as two requests.
- Quickstart receiver: checks the signature before inflating and caps body and inflated size.
- Release workflow: `contents: read`, actions pinned to commit SHAs, `latest` moves only for the highest version.

## 0.3.0

- OAuth 2.0 client credentials (`OAUTH2_*`): token cached, fetched again once on 401; token errors are logged without
  the secret.
- `BATCH_MAX_BYTES` (default 900,000): requests close before the 1 MiB body limit nginx applies by default.
- Outage drill (`bench/outage.mjs`) and the measured chart in the README: 20 seconds of 503, 5,960 of 5,960 records
  accepted.
- README: logo, real quickstart output, Bahasa Melayu section. Code of Conduct, issue and pull request templates.
- Test fix: the HTTP test no longer uses a 200 ms timeout for its normal request, which failed on a loaded machine.

## 0.2.0

- HMAC-SHA256 request signatures (`HMAC_SECRET`), with a reference verifier in `src/sign.js`.
- `Idempotency-Key` and `x-kafka-source` headers on every request.
- `Retry-After` on 429/503 is respected, capped by `RETRY_AFTER_MAX_MS`.
- Optional gzip request bodies (`HTTP_COMPRESS=gzip`).
- Prometheus `/metrics` and `/healthz` on `METRICS_PORT`.
- Waits for Kafka and the input topics at start-up instead of exiting.
- `examples/quickstart`: Kafka, producer, connector and a verifying receiver in one `docker compose up`.
- `bench/throughput.mjs` and measured numbers in the README.
- Container image on GHCR for every release.

## 0.1.0

- Kafka topics to an HTTP endpoint as ndjson, a JSON array or one request per record.
- Offsets committed only after a 2xx answer; endpoint failures retried with backoff.
- Bad records (`REJECT_STATUSES`, default 400 and 422) isolated by resending a refused batch record by record, then dropped
  or copied to `DLQ_TOPIC`; `ON_REJECT=stop` exits instead.
- Redirects not followed; JSON values sent as written; binary values as base64.
