---
packages:
  "@streamsy/sync": minor
---

## Experimental optimistic sync engine and Effect UI adapter

`@streamsy/sync` joins the published Streamsy packages as an experimental optimistic sync engine over Durable State streams and local views:

- **Headless sync engine (`@streamsy/sync`):** Declare reactive queries with `Sync.query` and optimistic mutations with `Sync.mutation` (whose `error` schema names server refusals, or `Schema.Never` for none). Confirm writes with `Sync.token` (re-exporting `Streamsy.token` from `@streamsy/core`) or `Sync.Txid`. A token that a written replica can never know, a follower that ends, and a throwing `optimistic` each report a `Sync.Failure`, and the next acquire after a lost follower opens a fresh replica. `@streamsy/sync/testing` provides `Sync.layerMemory` on an in-memory host without requiring `@effect/ui`.
- **Effect UI adapter (`@streamsy/sync/effect-ui`):** Provides `Live.Query` and `Live.Mutation` services, the `Live.Status` stream query, and `Live.layer`. Each `Live.Query` is an Effect UI stream query following its engine entry so commits update the cache without a refetch, while followers retry transient read failures and preserve last results and pending writes. `@effect/ui` is an optional peer dependency needed only by `@streamsy/sync/effect-ui` and `@streamsy/sync/effect-ui/testing` (`Live.layerMemory`).

See [Browser sync](https://streamsy.dev/docs/sync), [Effect UI](https://streamsy.dev/docs/sync/effect-ui), [Headless sync engine](https://streamsy.dev/docs/sync/engine), and the [`@streamsy/sync` reference](https://streamsy.dev/docs/reference/sync).
