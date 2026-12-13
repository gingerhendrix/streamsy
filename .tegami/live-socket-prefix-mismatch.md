---
packages:
  "@streamsy/cloudflare": patch
---

## A live socket prefix that does not match the routes is refused

When `live.websocket.prefix` differed from the `Http.routes` prefix, for example `live: { websocket: true }` with routes at `/streams`, an upgrade to `/streams/notes` was accepted with 101. The socket was keyed by `streams/notes` while commits named `notes`, so it never received a push and nothing reported the problem. The object now checks that the stream ID taken from the upgrade URL names a stream it stores. If not, it refuses the upgrade with 426 and logs an error that names the prefix and the stream ID. The client then reads that stream with long-poll. Correct setups are unchanged. To get live sockets back, set `live.websocket.prefix` to the prefix of your stream routes.
