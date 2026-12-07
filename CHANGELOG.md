# Changelog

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
