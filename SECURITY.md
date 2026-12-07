# Security

Please report vulnerabilities privately through GitHub: **Security → Report a vulnerability** on this repository. Do not open a public issue for them.

The connector never logs `HTTP_HEADERS`, `HMAC_SECRET`, `KAFKA_PASSWORD`, `OAUTH2_CLIENT_SECRET`, OAuth access tokens or the path and query of
`HTTP_URL`. A request that fetch refuses is logged without the refused value, and an access token that cannot be sent in a header is refused
without being printed.
