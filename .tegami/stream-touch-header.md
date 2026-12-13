---
packages:
  "@streamsy/http": patch
---

## The `Stream-Touch: false` read header

A `GET` that carries `Stream-Touch: false` reads the stream without renewing its sliding TTL. This covers catch-up reads, long-poll and SSE. It is a Streamsy extension to the Durable Streams protocol, like `Stream-Expected-Offset`. Any other value, or no header, keeps the protocol's renewal. The CORS preflight now allows the header, so a browser reader can send it.

`RemoteStreams` sends the header when a read or `readNext` passes `touch: false`. A server that ignores the header renews the TTL, as before, so the option is always safe to send. A live read over the WebSocket transport does not carry the option.

See [Streamsy extensions](https://streamsy.dev/docs/reference/http/protocol).
