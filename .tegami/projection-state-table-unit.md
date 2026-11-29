---
packages:
  "@streamsy/projection": minor
---

## Build frontier read models on `StateTable.unit`

Call `StateTable.unit(table)` in a `Projection.mapAccumBatch` handler under `Commit.transaction` with `frontier: true`. It creates a missing output, syncs the table, and returns `UnitRows`. `get` reads the unit's own writes before the stored rows. `upsert` and `remove` record one change for each call, with its headers, and skip a row that has not changed. Return `changes()`, and the kernel appends them with the frontier rows in one append. See [Publish frontier rows from a fold](https://streamsy.dev/docs/projections/fold-by-key#publish-frontier-rows-from-a-fold).
