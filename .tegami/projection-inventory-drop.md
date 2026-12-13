---
packages:
  "@streamsy/projection": minor
---

## `Projection.inventory` and `Projection.drop` work from the stored records

A unit now records each exclusively owned generation output of its binding, routed or not, under the existing route record keys. The transaction write path records them in the transaction of the first unit, after the stale-route forget. The producer write path records each output when a pin first claims it. A binding that ran before this release gets its records on its next unit. `Projection.retire` uses the records as well as the declared address, so it also finds a stream that an earlier output route named. No stored key or format changes.

`Projection.inventory(declaration | { id })` lists every binding of an id in every generation, with its encoded params, its record (`"live"`, `"retired"` or `"absent"`) and the number of streams it owns. It needs no declaration. `Projection.drop({ id }, { streams })` retires every binding of the id from the records alone, removes or closes the streams they name, and deletes the id's pending marks and trigger cursors. `CheckpointStoreApi` gains the optional `inventory` method, which `fromStore` provides, and the `StoredBinding` type.
