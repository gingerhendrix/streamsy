---
packages:
  "@streamsy/projection": patch
---

## Forward `closed: true` when a source closes without a write

A chained projection with `frontier: true` or `frontier: X` now forwards `closed: true` when a source closes without another write. This applies when your projection reads a State input with a frontier collection. Before, the downstream projection could miss the close. `View.circuit` had the same fault.

You do not need to change your code. Rows written before this release do not change. If a chained projection already lost a close, rebuild it to get the closed row.

See [Publish a frontier](https://streamsy.dev/docs/projections/frontier#the-rows).
