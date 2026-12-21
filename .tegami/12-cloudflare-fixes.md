---
subject: Cloudflare Durable Object host fixes
packages:
  "@streamsy/cloudflare": patch
---

## Logging, alarms, retries, and live sockets

- **Startup failures and route defects are logged:** Before, a `StreamsyObject` answered a failed startup with 503 and a route defect with 500 without logging anything. Both cases now write an `ERROR` log with the cause before returning the same response. The 500 body stays `Internal server error` without the defect, and a link conflict log names the conflicting stream. A failed startup is not cached and retries on each request and alarm, so consecutive startup failures with the same cause log at most once a minute with skipped attempts counted in the `repeats` annotation. A different cause logs immediately and starts a new count, so causes that alternate are each logged. `objectHandlers` from `@streamsy/alchemy` shares the startup path and gets the same logging. See [Object lifecycle](https://streamsy.dev/docs/servers/cloudflare#object-lifecycle).
- **Mismatched `live.websocket.prefix` is refused with 426:** Before, when `live.websocket.prefix` differed from the `Http.routes` prefix, an upgrade was accepted with 101 but never received pushes. The object now checks that the stream ID taken from the upgrade URL names a stream it stores. If not, it refuses the upgrade with 426 and logs an error naming the prefix and stream ID, so the client falls back to long polling. Set `live.websocket.prefix` to match your stream routes prefix to restore live sockets. See [Follow streams over WebSockets](https://streamsy.dev/docs/servers/cloudflare/live-sockets).
- **`PATCH` requests reconcile the alarm:** Before, `StreamsyObject` reconciled its alarm after `PUT`, `POST`, and `DELETE`, but not after `PATCH`. Wakeups, pending marks, or TTL streams created in custom `PATCH` routes therefore stayed unarmed until a later write. The host now reconciles after `PATCH` requests too, rejected requests included. `objectHandlers` from `@streamsy/alchemy` shares this middleware.
- **Jittered default wakeup retry schedule:** A wakeup without a `retry` option previously backed off on a fixed 1 s, 2 s, 4 s schedule up to 1 hour. Each delay is now jittered by up to 20% either way (keeping the 1 s start and 1 hour cap), matching the projection runner default. Custom `retry` schedules are unchanged.
