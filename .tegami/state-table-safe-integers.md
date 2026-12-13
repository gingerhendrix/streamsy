---
packages:
  "@streamsy/projection": patch
---

## `StateTable` on SQL ignores the app's `SafeIntegers` setting

On `BunStorage`, an app that set `SqlClient.SafeIntegers` to `true` on the fiber made the SQL `StateTable` read its head's `epoch` and `snapshot_open` as `bigint` values. The first snapshot start then failed the unit with `TypeError: Invalid mix of BigInt and other type in addition`. The table's own statements now read integers as numbers, as the stream storage reads already did. A handler's own SQL keeps the app's setting, inside a `transaction: true` projection too. No code changes are needed.
