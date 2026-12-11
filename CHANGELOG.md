# Changelog

## 0.1.0

First release.

### Added

- `server` package: an `http.HandlerFunc` that upgrades requests to Rennari sockets, with events, namespaces, rooms, replies and acknowledgements.
- `client` package: events, namespaces, acknowledgements with retries that reuse the same id, and session resume when `Connect` is called again.
- `protocol` package: MessagePack and JSON frames, validation of event names, namespaces, ids and offsets, and `ToInt64` for MessagePack integers, JSON numbers and decimal strings.
- Two-layer authentication: a required app token (header, or a first `auth` frame for browsers) compared in constant time, then an optional `AuthCb`. A failed login closes the socket with code 4001.
- `AllowedOrigins` for browser origins, with HTTP 403 for other origins.
- Session recovery with a replay buffer (`RecoveryWindow`, `RecoveryBufferLimit`), identity matching on resume and offsets on every event frame.
- Keepalive pings, a read limit of `MaxBytes`, and closing of clients that cannot keep up (code 1013).
- `rennari generate lite_app` and `rennari generate app`, which create projects with private YAML files and a generated `TOKEN_APP`.

### Known limits

- The Go client does not reconnect automatically and has no offline outbox. Call `Connect` again to resume.
- Browsers must use the JSON serializer. A server uses one serializer for all connections.
- Recovery state is kept in memory in one process.
