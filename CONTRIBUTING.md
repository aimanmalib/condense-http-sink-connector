# Contributing

Issues and pull requests are welcome.

```bash
npm install
npm test                                         # unit tests
docker run -d --rm --name kafka -p 9092:9092 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 apache/kafka-native:3.9.1
KAFKA_BROKERS=127.0.0.1:9092 node test/e2e.mjs   # end to end

# the NATS path: a NATS server with JetStream and one user
docker run -d --rm --name nats-e2e -p 4222:4222 nats:2.15.3 -js --user e2e --pass e2e-pass
NATS_URL=nats://127.0.0.1:4222 node test/e2e-nats.mjs
```

A change to delivery behaviour needs a test that fails without it. Every value an operator may want to change belongs in
`src/config.js` and the configuration table in the README.

## Mutation checks for the NATS path

The README says which end-to-end step fails when a guarantee is removed. After a change to `src/nats.js`, check that it is
still true: apply one line, run `node test/e2e-nats.mjs`, expect the step named, and `git checkout src/nats.js`.

| Remove | With | Step that must fail |
|---|---|---|
| acknowledge only after 2xx | `sed -i "s\|      const pushed = await inbox.push(toMessage(m));\|      m.ack(); const pushed = await inbox.push(toMessage(m));\|" src/nats.js` | 1 (A) |
| the in-progress signal | `sed -i "s\|for (const m of inbox.inHand()) m.js.working();\|void 0;\|" src/nats.js` | 3 (C) |
| skipping dead letters | `sed -i "s\|if (nats.dlq \&\& m.subject.endsWith(DLQ_SUFFIX)) {\|if (false) {\|" src/nats.js` | 4 (D) |
| waiting for the previous run's messages | `sed -i "s\|    inbox.hold();\|    release = null;\|" src/nats.js` | 2 (B) |

## README images and numbers

Every picture and number in the README comes from a run, never from hand edits. After a change that affects them, run them again:

- Outage chart: `KAFKA_BROKERS=127.0.0.1:9092 node bench/outage.mjs docs/data/outage.csv`, then
  `uv run --with matplotlib python bench/chart_outage.py`, then update the numbers quoted in the README (English and Malay).
- Throughput table: `KAFKA_BROKERS=127.0.0.1:9092 node bench/throughput.mjs 50000 100,500` (twice; quote the range). The README's
  numbers had the broker limited to one CPU (add `--cpus 1` to the `docker run` above).
- Quickstart screenshot: the steps at the top of `docs/tools/terminal_png.py`, then update the image's alt text.
- The example signature in "What a request looks like": `sign("quickstart-secret", body + "\n", "telematics-0-1520-1520", 1796643125000)`
  from `src/sign.js`; the Python verifier in the README must accept it.

## Releases

Raise `version` in `package.json`, add the CHANGELOG entry, then push one tag `vX.Y.Z`. Wait for the release workflow before
pushing another tag: GitHub keeps one waiting run per concurrency group and cancels it when a third tag arrives.
