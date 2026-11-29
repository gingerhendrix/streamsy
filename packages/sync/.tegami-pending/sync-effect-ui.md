---
packages:
  "@streamsy/sync": minor
---

## Mount optimistic sync in Effect UI

The experimental Effect UI adapter in `@streamsy/sync/effect-ui` provides `Live.Query` and `Live.Mutation` services, the `Live.Status` query, and `Live.layer`. Each `Live.Query` is an Effect UI stream query that follows its engine entry, so a commit updates the cache without a refetch, and a query recovers from a lost follower on its next read. Followers retry transient read failures while the engine preserves their last results and pending writes. `Live.layerMemory` for mounted tests comes from `@streamsy/sync/effect-ui/testing`, so `@streamsy/sync/testing` stays free of `@effect/ui`. [Effect UI adapter](https://streamsy.dev/docs/sync/effect-ui)
