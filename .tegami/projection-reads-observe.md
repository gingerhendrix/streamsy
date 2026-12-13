---
packages:
  "@streamsy/projection": patch
---

## Projection reads no longer renew a sliding TTL

A projection now reads its inputs with `touch: false`. This covers `Projection.attach`, `ProjectionWakeup.attach`, `Projection.follow`, `Projection.run`, `pass`, `current`, catch-up, state tables and triggers. Views circuits are projections and get the same behaviour.

Before, each read renewed an input created with `ttlSeconds`. The renewal is a commit, and the commit woke the binding again, so an attached binding over a sliding-TTL input never went idle. Now the binding runs once for each write and then stops. A projection observes its inputs and does not keep them alive: an input that only a projection reads expires when its TTL runs out. To keep it alive, read it from a client or append to it.

Over HTTP the reads send `Stream-Touch: false`. An older Streamsy server ignores the header and still renews the TTL.

No code changes are needed.

See [Attach a projection](https://streamsy.dev/docs/projections/attach).
