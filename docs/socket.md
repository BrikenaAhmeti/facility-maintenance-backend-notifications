# Notifications WebSocket v1

Connect to `GET /ws`. Browser clients offer the subprotocols `notifications` and
`bearer.<access-token>`. The server selects `notifications`. Non-browser clients can use
`Authorization: Bearer <access-token>`. Browser origins must match `CORS_ORIGIN`.

An active Identity membership is required at upgrade. The server sends
`{"type":"notifications.updated"}` after connecting and when the inbox changes. The client
refetches the inbox and unread count over HTTP. The server sends the same signal after
reconnecting to Redis so clients can recover updates missed during the outage.

The server closes the connection with code 1008 when the token or organization access
expires, when membership is suspended or revoked, or when a client sends a data frame.
It rechecks membership across replicas when an Identity snapshot arrives and during
each 25-second heartbeat. Reconnect with a current access token and refetch the inbox.

The v1 frame and subprotocol are independent of [RabbitMQ event versions](events.md).
