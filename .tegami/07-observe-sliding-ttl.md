---
subject: Observe streams without renewing sliding TTL
packages:
  "@streamsy/core": patch
  "@streamsy/http": patch
  "@streamsy/projection": patch
---

## Reads can opt out of sliding TTL renewal with `touch: false`

`ReadOptions` and `ReadNextOptions` accept `touch?: boolean` (default `true`). Passing `touch: false` observes a stream created with `ttlSeconds` without extending `expiresAt` or committing a renewal. Existing reads without `touch` behave as before.

```ts
const page = reader.read(id, { offset, touch: false });
const next = reader.readNext(id, { offset, cursor, touch: false });
```

## HTTP `Stream-Touch: false` header

A `GET` request carrying `Stream-Touch: false` reads a stream without renewing its sliding TTL across catch-up reads, long polls, and SSE. Any other value, or no header, keeps the protocol's renewal. `Http.routes` lists `Stream-Touch` in its `OPTIONS` preflight `access-control-allow-headers` so browser readers can send it.

`RemoteStreams` sends `Stream-Touch: false` whenever a `read` or `readNext` passes `touch: false`. A server that ignores the header still renews the TTL, so sending it is safe against older servers. Live reads over `live: "websocket"` do not carry the header.

See [`Stream-Touch`](https://streamsy.dev/docs/reference/http/protocol#stream-touch).

## Projection reads observe sliding-TTL inputs

All projection input reads now pass `touch: false`, including `Projection.attach`, `ProjectionWakeup.attach`, `Projection.follow`, `Projection.run`, `pass`, `current`, catch-up checks, `StateTable`, triggers, and `View.circuit` projections.

Before, each projection read renewed a sliding-TTL input, and that renewal commit woke the attached binding again in a loop. Now a binding runs once per write and goes idle. Because projections observe their inputs without keeping them alive, an input read only by projections expires when its TTL runs out. A client must read it with renewal or append to it to keep it alive. Over HTTP, projection reads send `Stream-Touch: false` (an older server ignores the header and still renews the TTL). No code changes are needed.

See [Attach a projection](https://streamsy.dev/docs/projections/attach).
