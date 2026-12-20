---
subject: HTTP server, remote client, and codemod fixes
packages:
  "@streamsy/http": patch
---

## WebSockets, long-poll caching, preflight headers, and codemod

- **Failed WebSocket frame reader ends the read:** With `live: "websocket"`, if the background WebSocket reader stopped on an unexpected error, `RemoteStreams` kept returning empty timed-out batches every 30 s. The stream then looked idle. Reads now fail with a retryable `TransportFault`, and the next read opens a new socket.
- **Idle long-poll timeouts skip redundant `HEAD` requests:** Before, `RemoteStreams` sent a `HEAD` after every timed-out `204` long poll to recover the stream's `Content-Type`. The Layer now caches the content type seen from `head`, `read`, `create`, `fork`, and `readNext`, and reuses it across long-poll and SSE reads. The cache holds up to 1,024 streams and evicts the oldest entry. `remove`, `404`, and `410` evict the entry, and `HEAD` is sent only when no type is cached.
- **Preflight allows fork headers and `Http.get` drains rejected bodies:** The `OPTIONS` preflight of `Http.routes` now includes `Stream-Forked-From`, `Stream-Fork-Offset`, and `Stream-Fork-Sub-Offset` in `access-control-allow-headers`. Cross-origin browsers can now send fork `PUT` requests without custom preflight middleware. `Http.get` also drains unread request bodies before answering `405` on methods other than `GET` or `HEAD`, keeping HTTP/1.1 connections reusable. See [Browsers and CORS](https://streamsy.dev/docs/servers/http#browsers-and-cors).
- **0.18 codemod keeps `@streamsy/serve` when subpaths are imported:** `scripts/codemods/0.18-http.ts` now keeps `@streamsy/serve` in `package.json` while any file in that folder still imports a subpath, such as `@streamsy/serve/cloudflare` or `@streamsy/serve/alchemy`. Before, it checked only `@streamsy/serve` and `@streamsy/serve/contract`.
