---
packages:
  "@streamsy/storage": patch
---

## Internal: the `SafeIntegers` guard moved to `@streamsy/core/internal`

The SQL storage reads use the shared guard from `@streamsy/core/internal` in place of their own copy. Storage reads integers as numbers whatever `SafeIntegers` the app sets, as before. No code changes are needed.
