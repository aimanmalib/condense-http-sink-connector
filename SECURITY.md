# Security

Please report vulnerabilities privately through GitHub: **Security → Report a vulnerability** on this repository. Do not open a public issue for them.

The connector never logs `HTTP_HEADERS`, `HMAC_SECRET`, `KAFKA_PASSWORD`, `OAUTH2_CLIENT_SECRET`, OAuth access tokens, the NATS credentials
(`NATS_PASSWORD`, `NATS_TOKEN`, `NATS_USER_SEED`, `NATS_NKEY`, `NATS_JWT`, `NATS_CREDS`) or the path and query of `HTTP_URL`. A user name, password or token inside `NATS_URL` is refused at start, and the refusal
does not repeat it. A request that fetch refuses is logged without the refused value, and an access token that cannot be sent in a header is refused
without being printed.
