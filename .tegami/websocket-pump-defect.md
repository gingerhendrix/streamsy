---
packages:
  "@streamsy/http": patch
---

## A failed WebSocket frame reader ends the read

With `live: "websocket"`, `RemoteStreams` reads each socket in a background fiber. If that fiber stopped on an unexpected error, a read never learned of it: it returned an empty timed-out batch every 30 s, so the stream looked idle and healthy. A read now fails with a retryable `TransportFault`, and the next read opens a new socket.
