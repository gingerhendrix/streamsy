---
packages:
  "@streamsy/http": patch
---

## The preflight allows the fork headers, and `Http.get` reads a rejected body

The `OPTIONS` preflight of `Http.routes` now lists `Stream-Forked-From`, `Stream-Fork-Offset` and `Stream-Fork-Sub-Offset` in `access-control-allow-headers`. A browser on another origin can send a fork `PUT` without its own CORS middleware.

`Http.get` answers a method other than `GET` or `HEAD` with `405`. It now reads the unread request body to its end first, as `Http.routes` does, so an HTTP/1.1 host can keep the connection.
