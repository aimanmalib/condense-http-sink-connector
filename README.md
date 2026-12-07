# Condense HTTP Sink Connector

Reads one or more Kafka topics and sends the records to an HTTP endpoint: a webhook, a REST API or a dashboard's ingest route. Built for [Condense](https://www.condense.io) pipelines, and it runs against any Kafka cluster.

- **At-least-once.** Offsets are committed only after the endpoint answers 2xx. While the endpoint is down or misconfigured, the connector keeps retrying and never skips a record.
- **Bad records do not block a partition.** Only `400` and `422` (configurable) mean "these records are wrong". A refused batch is resent record by record, so only the bad records are dropped or copied to a dead-letter topic.
- **A broken endpoint does not lose data.** No answer, redirects, `401`, `403`, `404`, `413`, `429` and `5xx` are treated as endpoint problems: retried with backoff, nothing committed. Redirects are not followed, because a redirected POST becomes a GET without the body.
- **Records arrive as written.** JSON values pass through unchanged, so large integers and `1.10` keep their exact text. Binary values and keys are sent as base64.
- **Named client.** Every request carries `User-Agent: condense-http-sink/<version>`. Cloudflare's browser integrity check answers the default agent of many HTTP libraries with 403 (error 1010), which is how this connector started: a relay in a Condense pipeline could not reach a dashboard behind Cloudflare.

## Run it

```bash
npm install
cp .env.example .env   # fill in the Kafka and HTTP values
npm start
```

With Docker:

```bash
docker build -t condense-http-sink .
docker run --env-file .env condense-http-sink
```

In Condense, publish this repository (or your fork) as an **Output Connector** and set the variables below as its ENVs. Use the Password type for `KAFKA_PASSWORD` and for `HTTP_HEADERS` when it holds a token. The defaults (`KAFKA_SSL=false`, `scram-sha-512`) match the SASL_PLAINTEXT / SCRAM-SHA-512 workspace cluster used in Configure 2026.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | required | Comma-separated broker addresses. |
| `INPUT_TOPICS` | required | Comma-separated topics to read. `INPUT_TOPIC` and `KAFKA_TOPIC` are accepted too. |
| `HTTP_URL` | required | Endpoint, `http://` or `https://`, without a user name or password. Logs show only its origin, since a path or query can hold a token. |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | none | SASL credentials. Set both or neither. |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` | `scram-sha-512`, `scram-sha-256` or `plain`. |
| `KAFKA_SSL` | `false` | `true` or `false`: TLS to the brokers. Anything else is refused at start. |
| `KAFKA_GROUP_ID` | `condense-http-sink` | Consumer group. Give each connector its own. |
| `KAFKA_CLIENT_ID` | `condense-http-sink` | Kafka client id. |
| `START_FROM` | `latest` | `latest` or `earliest`: where a new consumer group starts. |
| `HTTP_METHOD` | `POST` | `POST`, `PUT` or `PATCH`. |
| `HTTP_HEADERS` | none | JSON object of extra headers, e.g. `{"Authorization":"Bearer ..."}`. Never logged. `Content-Type`, `Content-Length`, `User-Agent`, `Host`, `Transfer-Encoding` and `Connection` are set by the connector and refused here. |
| `HTTP_USER_AGENT` | `condense-http-sink/<version>` | Override the agent. |
| `HTTP_TIMEOUT_MS` | `10000` | Per request. A timeout counts as an endpoint problem and is retried. |
| `BODY_FORMAT` | `ndjson` | `ndjson`, `json-array` or `single` (one request per record). |
| `PAYLOAD` | `value` | `value` sends the record value. `envelope` sends `{topic, partition, offset, timestamp, key, headers, value}`. |
| `BATCH_SIZE` | `100` | Records per request. With `single`, the number of records sent between offset commits. |
| `RETRIES` | `5` | Attempts per request before the batch is handed back to kafkajs, which retries it and then restarts the consumer from the last committed offset. Retrying never stops while the endpoint keeps failing. |
| `RETRY_BACKOFF_MS` | `1000` | First wait; doubles on every retry. The connector keeps its group heartbeat alive while it waits. |
| `REJECT_STATUSES` | `400,422` | 4xx codes that mean the records themselves are bad. `408` and `429` are not allowed here. |
| `ON_REJECT` | `drop` | `drop`: log, optionally copy to the DLQ, continue. `stop`: commit what was delivered and exit with code 1, so the failure shows up instead of looping. |
| `DLQ_TOPIC` | none | Kafka topic that receives bad records with headers `x-sink-status` and `x-sink-source` (`topic/partition/offset`). |

Values that are JSON are sent as written. Other text is sent as a JSON string in `ndjson` and `json-array`, and as `text/plain` in `single`. Values that are not valid UTF-8 are sent as base64 strings, and the envelope adds `value_encoding: "base64"` (or `key_encoding`). A null value (tombstone) is sent as `null`.

## What a request looks like

`BODY_FORMAT=ndjson`, `PAYLOAD=value`, one record from the Condense telematics simulator (a batch has one such line per record):

```http
POST /ingest HTTP/1.1
content-type: application/x-ndjson
user-agent: condense-http-sink/0.1.0

{"vehicleId":"20101090","timestamp":1796643125,"location":{"lat":-75.0981,"lon":83.321},"speed":44.65,"rpm":1456,"fuelLevel":52.74,"engineTemp":90,"tirePressure":{"frontLeft":31.5,"frontRight":31.02,"rearLeft":34.98,"rearRight":32.91},"ignition":"on"}
```

## Tests

```bash
npm test                                         # unit tests, no Kafka needed
KAFKA_BROKERS=127.0.0.1:9092 node test/e2e.mjs   # against a real broker
```

CI runs both, the second against a single-node Kafka service. The end-to-end run starts the connector four times against a local endpoint:

1. The endpoint answers 503: nothing may be committed, and a stop signal (`SIGTERM`) during the retries must stop the connector within 5 seconds.
2. The endpoint recovers: all 250 records from the outage must arrive.
3. One record answered 422 inside an ndjson batch: the batch is resent record by record, the bad record lands in the DLQ, the other nine arrive, and nothing already delivered is sent again.
4. `ON_REJECT=stop`: the connector must exit with code 1 on the bad record.

Moving the offset commit before the HTTP call makes step 2 fail with records missing.

## Limits

- Delivery is at-least-once, so an endpoint can see a record twice after a restart or a rebalance. Use the `envelope` payload's `topic`/`partition`/`offset` as an idempotency key if that matters.
- Within one partition, records are sent in order, one partition batch at a time (the kafkajs default).
- No request signing beyond static headers.

## License

Apache-2.0
