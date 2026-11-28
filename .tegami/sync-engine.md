---
packages:
  "@streamsy/sync": minor
---

## Reconcile optimistic mutations with State streams

Use the experimental `@streamsy/sync` engine to watch local query results, apply optimistic mutations, and reconcile them when the server confirms a write. The testing entry point provides an in-memory host for the engine and its State streams. [Optimistic sync](https://streamsy.dev/docs/sync)
