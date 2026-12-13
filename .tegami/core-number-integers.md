---
packages:
  "@streamsy/core": patch
---

## Internal: one `SafeIntegers` guard for Streamsy's SQL reads

`@streamsy/core/internal` now exports the guard that runs Streamsy's own SQL statements with integers read as numbers. `@streamsy/storage` and the SQL `StateTable` in `@streamsy/projection` share it. The internal entry point is not public API. No code changes are needed.
