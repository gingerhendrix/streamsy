---
packages:
  "@streamsy/sync": minor
---

## Reconcile optimistic mutations with State streams

Use the experimental `@streamsy/sync` engine to watch local query results, apply optimistic mutations, and reconcile them when the server confirms a write. Declare queries with `Sync.query` and mutations with `Sync.mutation`, whose `error` schema names its refusals (`Schema.Never` for none). Confirm a write with `Sync.token`, which re-exports `Streamsy.token` from `@streamsy/core`, or with `Sync.Txid`. A token that a written replica can never know, a follower that ends, and a throwing `optimistic` each report a `Sync.Failure`, and the next acquire after a lost follower opens a new replica. `@streamsy/sync/testing` provides an in-memory host for the engine and its State streams. [Sync engine](https://streamsy.dev/docs/sync/engine)
