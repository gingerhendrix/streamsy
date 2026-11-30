---
packages:
  "@streamsy/views": minor
---

## Maintain views from local State rows

Use `View.local` to seed (with optional pre-engine seed filtering) and incrementally update named views from State rows your application already holds. Acquire `View.localHost` in an Effect scope to run `open`, `apply`, and `close` across multiple circuits in one atomic transaction, read committed rows with `rows()`, and use the keyed output changes from `seeded` and `apply` to update downstream consumers. See [Maintain local views](https://streamsy.dev/docs/views/local).

## Publish frontier rows from `View.circuit`

Add `Streamsy.frontier` to a fixed State output and set `frontier: true` on `View.circuit`. The circuit excludes input frontier collections from view relations and appends direct and forwarded source offsets after its derived rows in the same transaction and append, including units that only advance source offsets. An input that closes gets a row with `closed: true`, and a removed or expired input gets none. Set `frontier` to a frontier stream class in place of `true` to write the rows to that stream as part of the unit. (`View.live` does not emit frontier rows.) See [Publish frontier rows](https://streamsy.dev/docs/views/declare-and-run#publish-frontier-rows) and [Publish a frontier](https://streamsy.dev/docs/projections/frontier).

With `frontier: true`, the row of a closed input that did not move is written again, with the same value, in each later unit. The row is an upsert, so readers see no change.
