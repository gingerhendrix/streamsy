---
packages:
  "@streamsy/views": minor
---

## Maintain views from local State rows

Use `View.local` to seed (with optional pre-engine seed filtering) and incrementally update named views from State rows your application already holds. Acquire `View.localHost` in an Effect scope to run `open`, `apply`, and `close` across multiple circuits in one atomic transaction, read committed rows with `rows()`, and use the keyed output changes from `seeded` and `apply` to update downstream consumers. See [Maintain local views](https://streamsy.dev/docs/views/local).

## Publish frontier rows from `View.circuit`

`View.circuit` now supports the unified `frontier` option:

- **`frontier: true`:** Add a `Streamsy.frontier` collection to a fixed State output. The circuit excludes input frontier collections from view relations and appends direct and forwarded source offsets after its derived rows in the same transaction and append, including units that only advance input offsets.
- **`frontier: FrontierStream`:** Pass a frontier stream class (or `Projection.perGeneration` of it) in place of `true` to write frontier rows to a separate frontier stream as part of the unit.

An input that closes emits a row with `closed: true` (under `frontier: true`, a closed input's row is upserted again on later units with the same value); a removed or expired input emits no row. (`View.live` does not emit frontier rows.) See [Publish frontier rows](https://streamsy.dev/docs/views/routing-and-frontiers#publish-frontier-rows) and [Publish a frontier](https://streamsy.dev/docs/projections/frontier).
