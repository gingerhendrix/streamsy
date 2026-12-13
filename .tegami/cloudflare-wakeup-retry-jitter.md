---
packages:
  "@streamsy/cloudflare": patch
---

## The default wakeup retry schedule is jittered

A wakeup without a `retry` option backed off on a fixed schedule: 1 second, doubling to 1 hour. Many Durable Objects that failed in the same outage retried at the same moments. Each delay is now jittered by up to 20% either way, the same way as the projection runner's default retry. The 1 second start and the 1 hour cap are unchanged. A wakeup with its own `retry` schedule is not affected. No code changes are needed.
