---
packages:
  "@streamsy/http": patch
---

## An idle `RemoteStreams` long poll sends no `HEAD`

A long poll that times out answers `204` without `Content-Type`. `RemoteStreams` used to send a `HEAD` after each one to learn the stream's content type, so an idle follower made two requests every timeout. The layer now remembers the content type it last saw for each stream, from `head`, `read`, `create`, `fork` and `readNext`, and sends the `HEAD` only when it knows none. An SSE connection uses the same remembered type. A `remove`, or a `404` or `410` answer, forgets the stream's type. The layer remembers up to 1,024 streams and drops the oldest after that.
