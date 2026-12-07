// Kafka errors that waiting will not fix: they need a person (credentials, ACLs). kafkajs reports protocol errors with a
// `type` (e.g. TOPIC_AUTHORIZATION_FAILED) and SASL failures by error name (KafkaJSSASLAuthenticationError).
const PERMANENT = /AUTHORIZATION_FAILED|SASL_AUTHENTICATION_FAILED|UNSUPPORTED_SASL_MECHANISM|ILLEGAL_SASL_STATE/;

export function permanentKafkaError(err) {
  return PERMANENT.test(err?.type || "") || /SASLAuthentication/.test(err?.name || "");
}
