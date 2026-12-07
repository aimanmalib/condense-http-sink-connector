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
```

A change to delivery behaviour needs a test that fails without it. Every value an operator may want to change belongs in
`src/config.js` and the configuration table in the README.
