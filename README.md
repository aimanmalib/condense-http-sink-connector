# Condense HTTP Sink Connector

Reads one or more Kafka topics and sends the records to an HTTP endpoint: a webhook, a REST API or a dashboard's ingest route. Built for [Condense](https://www.condense.io) pipelines, and it runs against any Kafka cluster.

- **At-least-once.** Offsets are committed only after the endpoint answers 2xx. If the endpoint is down, the connector retries, then restarts from the last committed offset, so nothing is skipped.
- **Batching.** One request per `BATCH_SIZE` records as newline-delimited JSON (`ndjson`) or a JSON array, or one request per record.
- **Bad records do not block a partition.** A 4xx answer (other than 408/429) means the request itself is wrong: the records are logged and dropped, or copied to a dead-letter topic.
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

In Condense, deploy it as a custom connector from this repository (or your fork) and set the variables below on the connector.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | required | Comma-separated broker addresses. |
| `INPUT_TOPICS` | required | Comma-separated topics to read. `INPUT_TOPIC` and `KAFKA_TOPIC` are accepted too. |
| `HTTP_URL` | required | Endpoint, `http://` or `https://`. Logs show only its origin, since a path or query can hold a token. |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | none | SASL credentials. Set both or neither. |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` | `scram-sha-512`, `scram-sha-256` or `plain`. |
| `KAFKA_SSL` | `false` | `true` for TLS to the brokers. |
| `KAFKA_GROUP_ID` | `condense-http-sink` | Consumer group. Give each connector its own. |
| `KAFKA_CLIENT_ID` | `condense-http-sink` | Kafka client id. |
| `START_FROM` | `latest` | `earliest` to read a new group's topics from the beginning. |
| `HTTP_METHOD` | `POST` | `POST`, `PUT` or `PATCH`. |
| `HTTP_HEADERS` | none | JSON object of extra headers, e.g. `{"Authorization":"Bearer ..."}`. Never logged. |
| `HTTP_USER_AGENT` | `condense-http-sink/<version>` | Override the agent. |
| `HTTP_TIMEOUT_MS` | `10000` | Per request. A timeout counts as a retryable failure. |
| `BODY_FORMAT` | `ndjson` | `ndjson`, `json-array` or `single`. |
| `PAYLOAD` | `value` | `value` sends the record value. `envelope` sends `{topic, partition, offset, timestamp, key, headers, value}`. |
| `BATCH_SIZE` | `100` | Records per request (ignored by `single`). |
| `RETRIES` | `5` | Attempts per request for network errors, 408, 429 and 5xx. |
| `RETRY_BACKOFF_MS` | `1000` | First wait; doubles on every retry. |
| `ON_REJECT` | `drop` | On other 4xx answers: `drop` (log, optional DLQ, continue) or `stop` (restart from the last committed offset). |
| `DLQ_TOPIC` | none | Kafka topic that receives rejected records with headers `x-sink-status` and `x-sink-source` (`topic/partition/offset`). |

Values that are JSON are sent as JSON. Other values are sent as JSON strings in `ndjson` and `json-array`, and as `text/plain` in `single`.

## What a request looks like

`BODY_FORMAT=ndjson`, `PAYLOAD=value`, one record from the Condense telematics simulator (a batch has one such line per record):

```http
POST /ingest HTTP/1.1
Content-Type: application/x-ndjson
User-Agent: condense-http-sink/0.1.0

{"vehicleId":"20101090","timestamp":1796643125,"location":{"lat":-75.0981,"lon":83.321},"speed":44.65,"rpm":1456,"fuelLevel":52.74,"engineTemp":90,"tirePressure":{"frontLeft":31.5,"frontRight":31.02,"rearLeft":34.98,"rearRight":32.91},"ignition":"on"}
```

## Tests

```bash
npm test                                         # unit tests, no Kafka needed
KAFKA_BROKERS=127.0.0.1:9092 node test/e2e.mjs   # against a real broker
```

The end-to-end run starts the connector three times against a local endpoint: while the endpoint answers 503 (nothing may be committed), once it recovers (all 250 records from the outage must arrive), and with one record answered 422 in `single` mode (it must land in the DLQ, the rest arrive, nothing already delivered is sent again). Moving the offset commit before the HTTP call makes the second step fail with 0 of 250 records delivered.

## Limits

- Delivery is at-least-once, so an endpoint can see a record twice after a restart. Use the `envelope` payload's `topic`/`partition`/`offset` as an idempotency key if that matters.
- Records are sent in order within a partition, one partition batch at a time (the kafkajs default).
- No request signing beyond static headers.

## License

Apache-2.0
