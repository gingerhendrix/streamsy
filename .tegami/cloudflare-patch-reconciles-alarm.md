---
packages:
  "@streamsy/cloudflare": patch
---

## A `PATCH` request reconciles the object's alarm

A `StreamsyObject` reconciled its alarm after a `PUT`, `POST` or `DELETE` request, but not after a `PATCH`. A custom `PATCH` route that moved a wakeup's due time, wrote a pending projection mark or created a stream with a TTL left the alarm unarmed until a later write. The host now reconciles after a `PATCH` request too, rejected requests included. `objectHandlers` from `@streamsy/alchemy` shares this middleware and gets the same change. No code changes are needed.
