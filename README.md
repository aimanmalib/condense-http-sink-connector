<p align="center"><img src="docs/brand/logo.svg" width="112" height="112" alt="Condense HTTP Sink Connector"></p>

<h1 align="center">Condense HTTP Sink Connector</h1>

<p align="center"><a href="https://github.com/aimanmalib/condense-http-sink-connector/actions/workflows/test.yml"><img src="https://github.com/aimanmalib/condense-http-sink-connector/actions/workflows/test.yml/badge.svg" alt="test"></a> <a href="https://github.com/aimanmalib/condense-http-sink-connector/releases"><img src="https://img.shields.io/github/v/release/aimanmalib/condense-http-sink-connector?color=181818" alt="release"></a> <a href="https://github.com/aimanmalib/condense-http-sink-connector/pkgs/container/condense-http-sink-connector"><img src="https://img.shields.io/badge/image-ghcr.io-181818" alt="container image on GHCR"></a> <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-181818" alt="Apache-2.0 licence"></a></p>

<p align="center"><b>Kafka or NATS JetStream to any HTTP endpoint, without losing a record when the endpoint goes down.</b><br>
<i>Dari Kafka atau NATS JetStream ke mana-mana endpoint HTTP, tanpa kehilangan satu rekod pun bila endpoint jatuh.</i><br>
<a href="#quick-start">Quick start</a> · <a href="#configuration">Configuration</a> · <a href="#limits">Limits</a> · <a href="#bahasa-melayu">Bahasa Melayu</a><br>
Built in Malaysia by <a href="https://aimanmalib.com">Aiman Malib</a> · <a href="https://sasateguh.com">Sasa Teguh</a></p>

A connector for [Condense](https://www.condense.io) pipelines that reads Kafka topics or a NATS JetStream stream (the broker Condense 3.0 embeds) and sends the records to a webhook, a REST API or a dashboard's ingest route. It runs against any other Kafka cluster or NATS server too. In the drill below, on Kafka, the endpoint answered 503 for 20 seconds while 100 records a second kept arriving: all 5,990 records written were accepted, the backlog cleared 4.0 seconds after the endpoint came back, and none was skipped. It signs requests, adds idempotency keys, speaks OAuth 2.0, and exposes Prometheus metrics. Each number on this page comes from a test or a measurement in this repository. This is a community project: Zeliot, which makes Condense, does not maintain it. For the other direction there is [condense-http-source-connector](https://github.com/aimanmalib/condense-http-source-connector) (a webhook or a polled REST API into NATS JetStream or Kafka); it checks this connector's signatures, and its end-to-end tests send Kafka records through this connector into it.

<p align="center"><img src="docs/images/outage-recovery.png" width="720" alt="Chart: records written to Kafka and records accepted by the endpoint over 60 seconds. During a 20-second 503 outage the accepted line stays flat, then jumps back to the written line 4.0 seconds after recovery; 5,990 written, 5,990 accepted."></p>

<p align="center"><sub>Measured with <a href="bench/outage.mjs"><code>bench/outage.mjs</code></a> on a local Kafka broker; raw samples in <a href="docs/data/outage.csv"><code>docs/data/outage.csv</code></a>.</sub></p>

```mermaid
flowchart LR
  K[(Kafka topics or<br/>NATS JetStream stream)] --> S[condense-http-sink]
  S -- "signed, batched request" --> E[HTTP endpoint]
  E -- "2xx: offset committed / message acknowledged" --> S
  E -- "400 / 422: bad record" --> D[(DLQ topic or subject)]
  E -- "down, 401, 5xx...: retry, nothing committed or acknowledged" --> S
```

## What it does

- **At-least-once.** A record's offset is committed only after the endpoint accepts it (2xx) or refuses it as bad (`400` or `422`, next point). While the endpoint is down or fails in any other way, the connector keeps retrying and never skips a record, across restarts and rebalances too.
- **Kafka or NATS JetStream.** `KAFKA_BROKERS` reads Kafka topics as a consumer group. `NATS_URL` reads a JetStream stream through one durable pull consumer, with the setting names of the [Condense NATS connectors](https://github.com/condense-io/nats-kafka-sink-connector): a message is acknowledged only after the endpoint accepted it, and messages are sent in stream order, across restarts too. Everything below applies to both unless it names one.
- **Bad records do not block a partition.** Only `400` and `422` (configurable) mean "these records are wrong". A refused batch is resent record by record, so only the bad records are dropped or copied to a dead-letter topic.
- **A broken endpoint does not lose data.** No answer, redirects, `401`, `403`, `404`, `413`, `429` and `5xx` are treated as endpoint problems: retried with backoff (or the endpoint's `Retry-After`), nothing committed. Redirects are not followed, because a redirected POST becomes a GET without the body.
- **Receivers can trust and dedupe what arrives.** Optional HMAC-SHA256 signatures over the bytes actually sent and the idempotency key, so a receiver can check a request before inflating it and a captured request cannot be replayed under a new key; an `Idempotency-Key` on every request.
- **Endpoint auth.** Static headers, or OAuth 2.0 client credentials with the token cached and refreshed on 401.
- **Bodies sized for real servers.** Requests close at `BATCH_MAX_BYTES` (900 kB by default) of encoded body, so base64, escaping and the envelope are counted and requests stay under the 1 MiB body limit nginx applies out of the box.
- **Records arrive as written.** JSON values pass through unchanged, so large integers and `1.10` keep their exact text. Binary values and keys are sent as base64.
- **Operable.** Prometheus `/metrics` and `/healthz`, a log line every 30 seconds, and the reason whenever a request gets no answer. At start-up it waits up to 10 minutes for Kafka and its topics (it often starts first); wrong credentials or a missing permission stop it at once with the reason.
- **Named client.** Every request carries `User-Agent: condense-http-sink/<version>`. Cloudflare's browser integrity check answers the default agent of many HTTP libraries with 403 (error 1010), which is how this connector started: a relay in a Condense pipeline could not reach a dashboard behind Cloudflare.

## Quick start

```bash
cd examples/quickstart
docker compose up --build
```

This starts Kafka, a producer writing telematics records for five trucks, the connector, and a receiver that checks every signature. A real run:

<p align="center"><img src="docs/images/quickstart.png" width="720" alt="Terminal output of the quickstart: the connector waits for the telematics topic, then sends; the receiver prints batches with signature ok and idempotency keys; the metrics endpoint shows 374 records delivered in 351 requests, all HTTP 200."></p>

Metrics are on http://localhost:9464/metrics. The first seconds also show a few kafkajs errors (`This server does not host this topic-partition`, `The group coordinator is not available`) while the producer creates the topic; they stop once it exists. The picture leaves them out. Stop with Ctrl+C, then `docker compose down`.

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

Each release is also published as `ghcr.io/aimanmalib/condense-http-sink-connector:v<version>`, from 0.5.1 also as `:<version>` (`:0.5.1`), and the newest as `:latest`, for amd64 and arm64.

In Condense, publish this repository (or your fork) as an **Output Connector** and set the variables below as its ENVs. Use the Password type for `KAFKA_PASSWORD`, `NATS_PASSWORD`, `NATS_TOKEN` and the other NATS credentials, `HMAC_SECRET`, `OAUTH2_CLIENT_SECRET` and for `HTTP_HEADERS` when it holds a token. The defaults (`KAFKA_SSL=false`, `scram-sha-512`) match the SASL_PLAINTEXT / SCRAM-SHA-512 workspace cluster used in Configure 2026. For the Embedded NATS JetStream Broker of Condense 3.0, or your own NATS server, see [Reading from NATS JetStream](#reading-from-nats-jetstream); that path is tested against a real NATS server in CI and has not been run inside a Condense workspace yet.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | required for Kafka | Comma-separated broker addresses. `KAFKA_BOOTSTRAP_SERVERS` is accepted too. Setting `NATS_URL` instead selects NATS JetStream (next section). |
| `SOURCE_BROKER` | none | `kafka` or `nats`. Only needed when both `KAFKA_BROKERS` and `NATS_URL` are set (a platform may set the variables of both for every connector): it says which one this connector reads, and the other broker's settings are then ignored with a warning in the log. Both set without it is refused. |
| `INPUT_TOPICS` | required for Kafka | Comma-separated topics to read. `INPUT_TOPIC` and `KAFKA_TOPIC` are accepted too. |
| `HTTP_URL` | required | Endpoint, `http://` or `https://`, without a user name or password. Logs show only its origin, since a path or query can hold a token. |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | none | SASL credentials. Set both or neither. |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` | `scram-sha-512`, `scram-sha-256` or `plain`. |
| `KAFKA_SSL` | `false` | `true` or `false`: TLS to the brokers. Anything else is refused at start. |
| `KAFKA_GROUP_ID` | `condense-http-sink` | Consumer group. Give each connector its own. |
| `KAFKA_CLIENT_ID` | `condense-http-sink` | Kafka client id. |
| `START_FROM` | `latest` | `latest` or `earliest`: where a new consumer group starts. Also where a partition resumes if its committed offset was deleted by retention: see [Limits](#limits). |
| `HTTP_METHOD` | `POST` | `POST`, `PUT` or `PATCH`. |
| `HTTP_HEADERS` | none | JSON object of extra headers, e.g. `{"Authorization":"Bearer ..."}`. Never logged. Headers the connector sets itself (table below) are refused here. |
| `HTTP_USER_AGENT` | `condense-http-sink/<version>` | Override the agent. |
| `HTTP_TIMEOUT_MS` | `10000` | Per request, including its one retry with a new OAuth token after a 401; the token request has its own timer of the same length. A timeout counts as an endpoint problem and is retried. |
| `HTTP_COMPRESS` | `none` | `gzip` compresses request bodies (`Content-Encoding: gzip`). |
| `HMAC_SECRET` | none | Signs every request (see [Verifying signatures](#verifying-signatures)). |
| `SIGNATURE_HEADER` | `x-signature` | Header that carries the signature. `none` is refused while `HMAC_SECRET` is set. |
| `IDEMPOTENCY_HEADER` | `idempotency-key` | Header that carries the request key. `none` turns it off. |
| `OAUTH2_TOKEN_URL` | none | Turns on OAuth 2.0 client credentials: `Authorization: Bearer <token>` on every request. |
| `OAUTH2_CLIENT_ID` / `OAUTH2_CLIENT_SECRET` | required with the above | Client credentials. Never logged. |
| `OAUTH2_SCOPE` / `OAUTH2_AUDIENCE` | none | Sent with the token request when set. |
| `OAUTH2_AUTH_METHOD` | `basic` | `basic` (credentials in the Authorization header, RFC 6749 §2.3.1) or `post` (in the form body). |
| `BODY_FORMAT` | `ndjson` | `ndjson`, `json-array` or `single` (one request per record). |
| `PAYLOAD` | `value` | `value` sends the record value. `envelope` sends `{topic, partition, offset, timestamp, key, headers, value}`; with NATS, `{stream, subject, sequence, timestamp, headers, value}`. |
| `BATCH_SIZE` | `100` | Records per request. With `single`, the number of records sent between offset commits. `BATCH_MAX_MESSAGES` is accepted too. |
| `BATCH_MAX_BYTES` | `900000` | A request closes before its record data passes this size; `0` = no limit. A single larger record is sent alone. |
| `RETRIES` | `5` | Attempts per request before the batch is handed back to kafkajs, which retries it and then restarts the consumer from the last committed offset. Retrying never stops while the endpoint keeps failing. |
| `RETRY_BACKOFF_MS` | `1000` | First wait; doubles on every retry. The connector keeps its group heartbeat alive while it waits. |
| `RETRY_AFTER_MAX_MS` | `60000` | Longest wait the connector accepts from an endpoint's `Retry-After`. |
| `STARTUP_TIMEOUT_S` | `600` | How long start-up waits for Kafka and the topics before exiting with code 1. `0` = wait for ever. Authentication and authorization errors exit at once. `ILLEGAL_SASL_STATE`, which SASL settings against a listener without SASL also cause, is retried until this timeout, with the reason in every log line. |
| `REJECT_STATUSES` | `400,422` | 4xx codes that mean the records themselves are bad. `408` and `429` are not allowed here. |
| `ON_REJECT` | `drop` | `drop`: log, optionally copy to the DLQ, continue. `stop`: commit what was delivered and exit with code 1, so the failure shows up instead of looping. |
| `DLQ_TOPIC` | none | Kafka topic that receives bad records with headers `x-sink-status` and `x-sink-source` (`topic/partition/offset`). |
| `METRICS_PORT` | off | Serves `/metrics` (Prometheus) and `/healthz` on this port. A port already in use stops start-up with the reason. |
| `METRICS_HOST` | `0.0.0.0` | Address the metrics server listens on; `127.0.0.1` keeps it off the network. |

Values that are JSON are sent as written. Other text is sent as a JSON string in `ndjson` and `json-array`, and as `text/plain` in `single`. Values that are not valid UTF-8 are sent as base64 strings, and the envelope adds `value_encoding: "base64"` (or `key_encoding`). A null value (tombstone) is sent as `null`.

### Reading from NATS JetStream

Set `NATS_URL` instead of `KAFKA_BROKERS`. The names and values are those of the Condense NATS connectors, so the settings of a "NATS to …" connector in the Library can be reused. Everything about the HTTP side (`HTTP_*`, `HMAC_SECRET`, `OAUTH2_*`, `BODY_FORMAT`, `PAYLOAD`, `BATCH_SIZE`, `BATCH_MAX_BYTES`, `RETRIES`, `REJECT_STATUSES`, `ON_REJECT`, metrics) is the same as above. `INPUT_TOPICS`, `START_FROM` and `DLQ_TOPIC` are Kafka settings and are refused with `NATS_URL` (ignored with a warning when `SOURCE_BROKER=nats` is set).

| Variable | Default | Meaning |
|---|---|---|
| `NATS_URL` | required for NATS | Server URL, or several separated by commas. A user name, password or token inside it is refused at start: the client library would ignore it. Use `NATS_AUTH_MECHANISM`. |
| `STREAM_NAME` | required | The stream to read. It must exist: the connector looks it up and never creates or changes it. |
| `STREAM_SUBJECTS` | required | Comma-separated subjects to read, wildcards allowed (`telemetry.>`). The connector checks at start that the stream captures each of them and stops with the stream's own subjects in the message if not. |
| `CONSUMER_NAME` | required | Durable pull consumer. The connector creates it when it is missing (explicit acknowledgement, unlimited redelivery) and keeps its subjects, `ACK_WAIT` and `MAX_ACK_PENDING` up to date. An existing consumer continues where it stopped. Give each connector its own. |
| `NATS_DELIVER_POLICY` | `all` | Where a new consumer starts: `all` (the stream's first message), `last` or `new`. Ignored once the consumer exists. |
| `NATS_AUTH_MECHANISM` | `NONE` | `NONE`, `USERNAME_PASSWORD` (`NATS_USERNAME`, `NATS_PASSWORD`), `TOKEN` (`NATS_TOKEN`), `NKEY` (`NATS_USER_SEED`), `JWT_NKEY` (`NATS_JWT`, `NATS_NKEY`) or `JWT_NKEY_FILE` (`NATS_CREDS_FILE`, or the file's content in `NATS_CREDS`). Compared exactly as written. Credentials are never logged. |
| `NATS_TLS_ENABLED` | `false` | TLS to the server. `NATS_TLS_CA` adds a private CA (PEM text, `\n` for line breaks is accepted); without it the system's CAs are used. |
| `NATS_TLS_MODE` | none | `MUTUAL_TLS` presents `NATS_TLS_CERT` and `NATS_TLS_KEY` (PEM text); without it they are ignored, with a warning in the log. `NATS_TLS_INSECURE_SKIP_VERIFY` is not supported and is refused. |
| `NATS_CLIENT_NAME` | `condense-http-sink` | Client name the server shows in its monitoring. |
| `ACK_WAIT` | `60s` | How long the server waits for an acknowledgement before it hands a message out again (`500ms`, `30s`, `2m`). While a message waits for the endpoint, the connector tells the server three times per `ACK_WAIT` that it is still working on it. |
| `MAX_ACK_PENDING` | `1000`, or 4 × `BATCH_SIZE` if larger | Most messages the server hands out before they are acknowledged. This is also the most the connector holds in memory while the endpoint is down. |
| `BATCH_MAX_WAIT` | `0s` | How long a batch that is not full waits for more messages after its first one. `0s` sends what is there at once; batches fill by themselves while an earlier request is in flight. |
| `DLQ_ENABLED` | `false` | `true` stores a refused record on its own subject plus `.dlq` (`orders.created` → `orders.created.dlq`) with headers `Dlq-Original-Subject`, `Dlq-Original-Stream`, `Dlq-Original-Stream-Sequence`, `Dlq-Original-Consumer`, `Dlq-Original-Timestamp`, `Dlq-Delivery-Attempts` and `Dlq-Failure-Reason`, waits for the stream to confirm it, and only then terminates the original. One stream with limits retention must capture all of those subjects (`orders.>` does, `orders.*` does not; for `STREAM_SUBJECTS=orders.*` add `orders.*.dlq`). The connector checks this at start against the stream's subject list and stops otherwise, because a dead letter nobody captures cannot be stored and a work-queue or interest stream would delete it. Subjects ending in `.dlq` are never sent to the endpoint while this is on. |

How delivery works on NATS:

- A message is acknowledged after its request got a 2xx, terminated after the endpoint refused it as bad (`400`/`422`, and after its dead letter is stored when `DLQ_ENABLED=true`), and otherwise kept: an endpoint that keeps failing is retried with the same records, in the same order, until it answers.
- A clean stop hands the messages it holds back to the server. At the next start the connector first waits for every message the previous run left unacknowledged (at once after a clean stop, up to `ACK_WAIT` after a crash) and sends them before newer ones.
- `ON_REJECT=stop` acknowledges what was delivered, leaves the bad record unacknowledged and exits with code 1.

## What a request looks like

`BODY_FORMAT=ndjson`, `PAYLOAD=value`, `HMAC_SECRET=quickstart-secret`, one record from the Condense telematics simulator (a batch has one such line per record):

```http
POST /ingest HTTP/1.1
content-type: application/x-ndjson
user-agent: condense-http-sink/0.6.0
idempotency-key: telematics-0-1520-1520
x-kafka-source: telematics/0/1520-1520
x-signature: t=1796643125,v1=9a0899ce798efbe49f8e2050a4ca901342a2fb823c4b17e91779fde2c4f371fe

{"vehicleId":"20101090","timestamp":1796643125,"location":{"lat":-75.0981,"lon":83.321},"speed":44.65,"rpm":1456,"fuelLevel":52.74,"engineTemp":90,"tirePressure":{"frontLeft":31.5,"frontRight":31.02,"rearLeft":34.98,"rearRight":32.91},"ignition":"on"}
```

| Header | Set when | Value |
|---|---|---|
| `content-type` | always | `application/x-ndjson`, `application/json` or `text/plain; charset=utf-8` |
| `user-agent` | always | `condense-http-sink/<version>` or `HTTP_USER_AGENT` |
| `authorization` | OAuth 2.0 is on | `Bearer <token>`, fetched again once when the endpoint answers 401 |
| `idempotency-key` | unless `IDEMPOTENCY_HEADER=none` | `<topic>-<partition>-<first offset>-<last offset>`; with NATS `<stream>-<first sequence>-<last sequence>` |
| `x-kafka-source` | reading Kafka | `<topic>/<partition>/<first offset>-<last offset>` |
| `x-nats-source` | reading NATS | `<stream>/<first sequence>-<last sequence>` |
| `x-signature` | `HMAC_SECRET` is set | `t=<unix seconds>,v1=<hex HMAC-SHA256 of t, SHA-256 of the key, and body>` |
| `content-encoding` | `HTTP_COMPRESS=gzip` | `gzip` |

`x-kafka-source` (or `x-nats-source`) is for logs and is not signed; take the topic, partition and offsets from the idempotency key, which is. The idempotency key is the same on every retry of a request, which covers the usual duplicate: the endpoint processed a request but its answer timed out. After a restart a batch can start at the same offset and end at a different one, so endpoints that must never see a record twice should dedupe per record: use `BODY_FORMAT=single`, where the key is one offset, or the `envelope` payload's `topic`/`partition`/`offset`.

## Verifying signatures

The signature is an HMAC-SHA256 over `<t>.<sha256(key)>.` followed by the request body **exactly as received**: the gzip bytes when `HTTP_COMPRESS=gzip`. `<sha256(key)>` is the hex SHA-256 of the `idempotency-key` header value (of the empty string when `IDEMPOTENCY_HEADER=none`); its fixed length means the signed text can only be split one way, even when topic names contain dots. Check it before decompressing or parsing anything, reject requests whose `t` is more than a few minutes old, and cap the size you are willing to inflate. The example request above verifies with secret `quickstart-secret` once the age check is off (its `t` is from when this page was written); a test runs both verifiers on it.

Node (the same function the tests and the quickstart receiver use):

```js
import { verify } from "./src/sign.js";
// rawBody = the request bytes before any decompression
verify(process.env.HMAC_SECRET, rawBody, req.headers["x-signature"], { key: req.headers["idempotency-key"] ?? "" });
```

Python (`key` = the `idempotency-key` header, `None` or `""` when absent):

```python
import hashlib, hmac, re, time

def verify(secret: str, raw_body: bytes, header: str | None, key: str | None = "", tolerance_s: int = 300) -> bool:
    parts = dict(p.split("=", 1) for p in (header or "").split(",") if "=" in p)
    t, v1 = parts.get("t", ""), parts.get("v1", "")
    if not re.fullmatch(r"[0-9]{1,12}", t) or not re.fullmatch(r"[0-9a-f]{64}", v1):
        return False
    if abs(time.time() - int(t)) > tolerance_s:
        return False
    k = hashlib.sha256((key or "").encode()).hexdigest()
    expected = hmac.new(secret.encode(), f"{t}.{k}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, v1)
```

## Metrics

With `METRICS_PORT` set, `GET /healthz` answers 200 while the consumer is in its group (with NATS: while the connection is up) and 503 otherwise, and `GET /metrics` serves the following. With NATS the `topic` label holds the stream name.

| Metric | Type | Meaning |
|---|---|---|
| `condense_http_sink_records_delivered_total{topic}` | counter | Records the endpoint accepted |
| `condense_http_sink_records_rejected_total{topic}` | counter | Bad records dropped or sent to the DLQ |
| `condense_http_sink_requests_total{status}` | counter | Requests by answer status, `0` = no answer |
| `condense_http_sink_request_duration_seconds` | histogram | Request duration |
| `condense_http_sink_last_delivery_timestamp_seconds` | gauge | Time of the last accepted request |
| `condense_http_sink_up` | gauge | 1 while the consumer is in its group (NATS: while connected) |
| `condense_http_sink_info{version}` | gauge | Connector version |

## Throughput

`bench/throughput.mjs` writes 50,000 telematics records (234 to 253 bytes each) to a two-partition topic and times the connector delivering all of them to a local endpoint that answers at once, start-up and group join included. Two runs of version 0.4.0 on a shared 16-core Linux host under a load average of about 17, with the broker limited to one CPU:

| `BATCH_SIZE` | Time | Records/s | Requests |
|---|---|---|---|
| 100 | 2.3 to 2.6 s | 19,047 to 22,009 | 504 |
| 500 | 1.3 to 1.6 s | 31,070 to 39,734 | 108 |

A real endpoint will be the limit long before the connector is. Raise `BATCH_SIZE` when the endpoint's latency, not its capacity, is the bottleneck.

```bash
KAFKA_BROKERS=127.0.0.1:9092 node bench/throughput.mjs 50000 100,500
```

## Tests

```bash
npm test                                         # unit tests, no Kafka needed
KAFKA_BROKERS=127.0.0.1:9092 node test/e2e.mjs   # against a real broker
NATS_URL=nats://127.0.0.1:4222 node test/e2e-nats.mjs   # against a real NATS server with JetStream
```

CI runs all three, the last two against a single-node Kafka service and a NATS server. The unit tests also run the README's example signature through both verifiers. The Kafka end-to-end run starts the connector nine times against a local endpoint:

1. The endpoint answers 503: nothing may be committed, and a stop signal (`SIGTERM`) during the retries must stop the connector within 5 seconds.
2. The endpoint recovers: all 250 records from the outage must arrive, gzipped, with signatures that verify over the bytes sent and the idempotency key, and `/metrics` and `/healthz` must report them.
3. One record answered 422 inside an ndjson batch: the batch is resent record by record, the bad record lands in the DLQ, the other nine arrive, and nothing already delivered is sent again.
4. `ON_REJECT=stop` with three good records before the bad one in the same batch: the connector must exit with code 1, and once started again it must not send the three good records a second time.
5. `START_FROM=latest` and a new consumer group: 20 records fetched while the endpoint answers 401 must all arrive after a restart.
6. The same after kafkajs moved the position itself: the records being retried are deleted (as retention would), kafkajs resets to the newest offset, and the 20 records written after that must all arrive after a restart.

Moving the offset commit before the HTTP call makes step 2 fail with records missing; dropping the commit of the start position makes steps 5 and 6 fail.

The NATS end-to-end run does the same against a NATS server (2.15.3), signed in with a user name and password:

1. The endpoint answers 503: no message may be acknowledged, and `SIGTERM` during the retries must stop the connector within 5 seconds.
2. The endpoint recovers: all 250 records arrive exactly once and in stream order, gzipped and signed, with `x-nats-source` and the idempotency key; `/metrics` and `/healthz` report them and the consumer has nothing left.
3. An 8-second outage with `ACK_WAIT=2s` while the connector runs: during it the server has redelivered nothing, and afterwards all 150 records arrive exactly once and in order.
4. One record answered 422 inside an ndjson batch with `DLQ_ENABLED=true`: the other ten arrive, the bad record is stored on `<subject>.dlq` with its `Dlq-*` headers and terminated, and its dead letter is not sent to the endpoint again.
5. `ON_REJECT=stop`: exit code 1 on a bad record after three good ones; started again, the three are not sent a second time.
6. `NATS_DELIVER_POLICY=new` with a new consumer: older messages are not sent, and 20 messages fetched while the endpoint answers 401 arrive after a restart.
7. The connector is killed (`SIGKILL`) with 30 messages in hand and 10 newer ones are published: the restart sends the 30 first, then the 10.
8. A wrong password stops the connector with exit code 1 and a message that names the settings to fix.
9. `DLQ_ENABLED=true` where a dead letter would be lost stops the start: no stream captures `<subject>.dlq`, the stream captures only some of those subjects, or it is a work queue.
10. The consumer is deleted while the connector runs: it exits with code 1 and names the consumer.

Acknowledging a message before the HTTP call makes step 1 fail; dropping the in-progress signal makes step 3 fail; sending dead letters like any other message makes step 4 fail (the stream fills with dead letters of dead letters); not waiting for the previous run's messages makes step 2 fail with records out of order.

## Limits

- Delivery is at-least-once, so an endpoint can see a record twice after a restart or a rebalance (see the idempotency key above).
- An endpoint that answers `400` or `422` to every record, for example because it expects another payload format, makes every record a bad record: they are dropped, or copied to `DLQ_TOPIC`. Set up a new endpoint with `ON_REJECT=stop` or a `DLQ_TOPIC`.
- With `START_FROM=latest`, a new group's start position is fixed when its first batch arrives. If the group rebalances before that (seconds after start), records written in between are not sent.
- Kafka deletes records older than the topic's retention whether they were sent or not. If the endpoint stays down longer than that, the connector resumes at the oldest record left with `START_FROM=earliest`, and at the newest with `START_FROM=latest`, skipping the rest. Keep retention longer than the outages you plan for, and use `earliest` when no record may be skipped.
- Within one partition, records are sent in order, one partition batch at a time (the kafkajs default).
- One endpoint per connector. Run one connector per endpoint, each with its own `KAFKA_GROUP_ID` or `CONSUMER_NAME`.
- NATS: run one instance per `CONSUMER_NAME`. Two instances on one consumer both deliver, but the order between them is not kept, and each start waits up to `ACK_WAIT` plus 5 seconds for messages the other one holds. The same wait happens when a message the previous run held was deleted by the stream's limits in the meantime.
- NATS: acknowledgements sent while the connection is down are lost. Within one run the connector recognises the copies the server sends again and does not send them to the endpoint twice; after a restart in that state (`ON_REJECT=stop` or an exit on an unexpected error included) the endpoint can see them again.
- NATS: a consumer that is deleted, a connection the server closed for good, and any error the connector does not expect end it with exit code 1, so that the platform restarts it and shows the reason. After such an exit the messages it held come back after `ACK_WAIT`.
- NATS: stream order is kept as long as the server does not hand a message out a second time. It does that when the connection is lost for longer than `ACK_WAIT`, and then a message can reach the endpoint twice or after a newer one. `PAYLOAD=envelope` carries the stream sequence for endpoints that must sort or dedupe.
- NATS: the idempotency key names the first and last sequence of a request. After a restart the same records can be grouped into different requests, so the key only matches when the batch is the same; with `BODY_FORMAT=single` it is one key per record.
- NATS: a stream with limits (age, size, count) deletes messages whether they were sent or not, like Kafka retention. A work-queue or interest stream keeps them until they are acknowledged.
- NATS: the connector has been run against a NATS server, not yet inside a Condense workspace. If you run it on the Embedded NATS JetStream Broker, please open an issue with what you saw.

## Bahasa Melayu

Connector ini membaca topik Kafka atau stream NATS JetStream (broker terbina dalam Condense 3.0) dan menghantar rekodnya ke endpoint HTTP: webhook, REST API atau laluan ingest papan pemuka. Ia dibina untuk saluran [Condense](https://www.condense.io), dan berjalan atas mana-mana kluster Kafka atau pelayan NATS.

- **Tiada rekod hilang bila endpoint jatuh.** Offset rekod hanya di-commit selepas endpoint menerimanya (2xx) atau menolaknya sebagai rekod rosak (400 atau 422). Bila endpoint jatuh atau gagal dengan cara lain (tiada jawapan, redirect, 401, 403, 404, 413, 429, 5xx), connector terus mencuba semula dan tidak melangkau apa-apa, termasuk selepas restart. Dalam ujian di atas, endpoint menjawab 503 selama 20 saat: kesemua 5,990 rekod tetap diterima.
- **Kafka atau NATS JetStream.** `KAFKA_BROKERS` membaca Kafka; `NATS_URL` membaca stream JetStream dengan nama tetapan yang sama seperti connector NATS Condense. Mesej hanya di-ack selepas endpoint menerimanya, dan tertib stream dikekalkan termasuk selepas restart.
- **Rekod rosak tidak menyekat aliran.** Hanya 400 dan 422 dikira rekod rosak. Batch yang ditolak dihantar semula satu demi satu, jadi hanya rekod rosak yang dibuang atau disalin ke topik DLQ.
- **Penerima boleh percaya dan menapis pendua.** Tandatangan HMAC-SHA256 atas bait yang dihantar dan idempotency key (contoh pengesah Node dan Python di atas), `Idempotency-Key` pada setiap request, OAuth 2.0 client credentials.
- **Mudah dipantau.** `/metrics` Prometheus dan `/healthz`.

Cara paling cepat mencuba: `cd examples/quickstart && docker compose up --build`. Untuk Condense, terbitkan repo ini sebagai **Output Connector** dan isi pemboleh ubah dalam jadual Configuration sebagai ENV.

## License

Apache-2.0. See [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

Made by [Aiman Malib](https://aimanmalib.com) at [Sasa Teguh](https://sasateguh.com), Malaysia.

## Work with Sasa Teguh

[![Work with Sasa Teguh: book a call](https://raw.githubusercontent.com/sasateguh/.github/main/assets/work-with-sasa-teguh.png)](https://sasateguh.com/book)

I built this project. I run [Sasa Teguh](https://sasateguh.com), a studio in Malaysia that builds websites found on Google and in AI answers, and sets up systems like this one for businesses.

[Book a call](https://sasateguh.com/book) · hello@sasateguh.com · [More from Sasa Teguh](https://github.com/sasateguh)
