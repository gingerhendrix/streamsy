---
subject: Live reads of an empty remote stream
packages:
  "@streamsy/http": patch
---

## Live reads of an empty stream keep one connection

`RemoteStreams` with `live: "websocket"` or `live: "sse"` now keeps one connection while a reader waits at `"-1"` on an empty stream. Before, each `readNext` at `"-1"` closed the connection and opened another with no delay, until the first message arrived. No message was lost, but the client sent hundreds of requests a second to the server.

This affected remote triggers of `Projection.attach` in 0.21.0, and `Projection.follow` with an empty remote input in 0.21.0 and earlier. Long polling and `follow` on a stream class were not affected. You do not need to change your code.
