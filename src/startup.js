// Kafka errors that waiting will not fix: they need a person (credentials, ACLs). kafkajs reports protocol errors with a
// `type` (e.g. TOPIC_AUTHORIZATION_FAILED) and SASL failures by error name (KafkaJSSASLAuthenticationError).
// ILLEGAL_SASL_STATE is not here: kafkajs rebuilds the connection and recovers from it (brokerPool.js).
const PERMANENT = /AUTHORIZATION_FAILED|SASL_AUTHENTICATION_FAILED|UNSUPPORTED_SASL_MECHANISM/;

export function permanentKafkaError(err) {
  return PERMANENT.test(err?.type || "") || /SASLAuthentication/.test(err?.name || "");
}
