---
subject: Projection inventory, drop, and owned stream records
packages:
  "@streamsy/projection": minor
---

## `Projection.inventory` and `Projection.drop` manage projections from stored records

A projection unit now records each exclusively owned generation output (routed or not) that it creates or claims for its binding. `Projection.retire` reads those records alongside the declared address, so it also finds a stream named by an earlier route of the output when that route uses the same stream template. Retire an old generation with the declaration that wrote it. Bindings that ran before 0.21 record their owned outputs on a later unit, with no stored key or format change.

- **`Projection.inventory(declaration | { id })`** lists every stored binding of a projection ID across all generations, with its encoded params, record status (`"live"`, `"retired"`, or `"absent"`), and owned stream count. It requires no declaration in code.
- **`Projection.drop(declaration | { id }, options?)`** retires every binding of the projection ID from stored records alone. It removes or closes their owned streams (`streams: "remove"` by default, or `"close"`), and deletes the projection ID's pending marks and trigger cursors.
- **`CheckpointStoreApi`** adds the optional `inventory` method (provided by `fromStore`) and exports the `StoredBinding` type.

See [`Projection.inventory`](https://streamsy.dev/docs/reference/projection/runners#projectioninventory) and [`Projection.drop`](https://streamsy.dev/docs/reference/projection/runners#projectiondrop).
