---
packages:
  "@streamsy/projection": patch
---

## Forward the close of a source that closes without a write

A projection with `frontier: true` or `frontier: X` that reads a State input with a frontier collection now forwards `closed: true` for a source that closes without another write. Before, the upstream projection wrote an open row and then a closed row at the same offset. When the downstream projection read both rows in one unit, it kept the open row and never forwarded the close. `View.circuit` had the same fault.

Rows written before this release do not change. If a chained projection already lost a close, rebuild it to get the closed row.

See [Publish a frontier](https://streamsy.dev/docs/projections/frontier#the-rows).
