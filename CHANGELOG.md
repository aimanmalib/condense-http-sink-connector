# Changelog

## Unreleased

- README: links to condense-http-source-connector, the connector for the other direction.
- The error text a token endpoint sends is quoted as JSON in the log, so a line break in it cannot start a new log line.

## 0.6.0

The connector now reads from NATS JetStream as well as Kafka. Condense 3.0 embeds a NATS JetStream broker and its
Library connectors are written for it; a connector that only read Kafka did not fit such a pipeline.

- **`NATS_URL` selects NATS JetStream**, with the setting names of the Condense NATS connectors (`STREAM_NAME`,
  `STREAM_SUBJECTS`, `CONSUMER_NAME`, `NATS_AUTH_MECHANISM` and its credentials, `NATS_TLS_*`, `ACK_WAIT`,
  `MAX_ACK_PENDING`, `BATCH_MAX_WAIT`, `NATS_DELIVER_POLICY`, `DLQ_ENABLED`). One durable pull consumer; a message is
  acknowledged only after the endpoint answered 2xx, terminated after a 400/422 (after its dead letter is stored on
  `<subject>.dlq` when `DLQ_ENABLED=true`), and kept otherwise.
- **Stream order is kept across restarts.** At start the connector waits for the messages a previous run left
  unacknowledged and sends them before newer ones. Measured on nats-server 2.15: messages handed back with an
  immediate nak return as 2, 3, ..., n, 1, and messages never handed out can overtake those waiting for `ACK_WAIT`;
  both are covered by end-to-end steps 2 and 7.
- While a message waits for a failing endpoint the server is told it is in progress, so an outage longer than
  `ACK_WAIT` causes no redeliveries (end-to-end step 3).
- Requests from NATS carry `x-nats-source: <stream>/<first>-<last sequence>` and an idempotency key derived from it;
  `PAYLOAD=envelope` sends `{stream, subject, sequence, timestamp, headers, value}`.
- New end-to-end suite `test/e2e-nats.mjs` (ten steps against a real NATS server) in CI; four mutations of the NATS
  path each fail the step that guards them.
- `DLQ_ENABLED=true` is checked at start: one stream with limits retention must capture every `<subject>.dlq`,
  otherwise the connector stops with the reason. In a work-queue or interest stream the dead letter would be deleted.
- Credentials inside `NATS_URL` are refused at start (the client library ignores them); a deleted consumer, or an
  unexpected error, ends the connector with exit code 1 instead of leaving it idle.
- Kafka: delivery does not change. The Kafka code moved from `index.js` to `src/kafka.js`; its unit tests and
  end-to-end steps pass as before. `KAFKA_BOOTSTRAP_SERVERS` and `BATCH_MAX_MESSAGES` are accepted as other names for
  `KAFKA_BROKERS` and `BATCH_SIZE`. Three settings a Kafka deployment could already have are now refused at
  start: `NATS_URL` next to `KAFKA_BROKERS` without `SOURCE_BROKER=kafka` (or `nats`), an unknown `SOURCE_BROKER`, and
  `DLQ_ENABLED=true` (use `DLQ_TOPIC`). A stop signal during start-up still leaves the consumer group.
- The last points come from two independent reviews of the NATS path before release. The start-up refusals and the
  deleted consumer are end-to-end steps 9 and 10; the settings are unit tests. The handling of an unexpected error in
  the sending loop and the retries around consumer creation have no test of their own.
- Not supported on NATS: `NATS_TLS_INSECURE_SKIP_VERIFY` (refused at start). Not done yet: a run inside a Condense
  workspace on the Embedded NATS JetStream Broker.

- README: this is a community project, not maintained by Zeliot; a contact link instead of booking a call.
- SECURITY: lists every secret the connector never logs (OAuth client secret and access tokens included).

## 0.5.1

Fixes from a fourth independent review, done before the connector was announced. No change to the signature scheme.

- **Records are no longer skipped after a restart when a partition has no committed offset yet** (a new consumer group,
  or a partition that has not had a 2xx). kafkajs kept the `START_FROM` position of such a partition in memory only, so
  after a restart, a rebalance or kafkajs's own restart after failed retries it looked up `latest` again, and the records
  it had fetched while the endpoint was failing (a wrong token, a 503) were never sent. The connector now commits the
  position a batch was fetched from, before sending anything of it, whenever it is not where the last batch ended: the
  first batch after a group join, and after kafkajs moved the position itself (a reset after `OFFSET_OUT_OF_RANGE`).
  End-to-end steps 5 and 6 fail without this (measured: 0 of 20 records after the restart).
- `ON_REJECT=stop` now commits what was delivered before exiting, including records sent just before the bad one in
  the same batch. Before, it committed nothing (kafkajs commits on that call only when an auto-commit interval or
  threshold is set),
  so every restart sent those records again. End-to-end step 4 now checks this.
- README Python verifier: a missing `idempotency-key` header (`None`) raised instead of counting as an empty key. A unit test
  now runs the README's Python verifier and checks the example signature with both verifiers.
- Corrections to the 0.5.0 notes. (1) "Both cases are now unit tests": only the Node verifier was tested; the Python one
  is tested from this release. (2) The 0.4.0 signed text could be split whenever the key **or the body** contained a dot
  (JSON numbers usually do), not only when the key did. The probe that moved key bytes into the body was itself wrong
  (0.4.0 rejected it too); it now uses a split that 0.4.0 accepts.
- An OAuth access token that cannot be sent in a header is refused without being printed; fetch's own error quoted it,
  and that error was logged.
- Refused at start, where each used to make every request fail: an `HTTP_USER_AGENT` with control characters or characters
  beyond Latin-1, other control characters and DEL inside an `HTTP_HEADERS` value (NUL, CR and LF already were), and an
  `OAUTH2_TOKEN_URL` with a user name or password. A request that fetch refuses is logged without quoting the refused value.
- Retry waits no longer leave an abort listener behind for every 3-second slice.
- Release workflow: only `vX.Y.Z` tags move `latest`, releases run one at a time, and each final release is also tagged
  without the `v` (`0.5.1`).
- The DLQ and quickstart producers set kafkajs's default partitioner explicitly, which removes its start-up warning
  (same behaviour).
- README: image tags; offsets of refused records are committed too; what happens when an outage outlives the topic's
  retention; an endpoint that refuses every record; `HTTP_TIMEOUT_MS` covers the retry after a 401; `x-kafka-source` is
  not signed; bench record sizes; kafkajs start-up errors in the quickstart.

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
