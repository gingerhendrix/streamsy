---
packages:
  "@streamsy/projection": patch
---

## The default binding retry schedule is jittered

Without `bindingRetry.schedule`, a failed binding backed off for exactly 1 s, 2 s, 4 s and so on up to 1 hour, so many bindings that failed together all retried at the same moment. The default schedule now jitters each delay by up to 20% either way, as the pass retry schedule already does, and still never waits more than 1 hour. It keeps the 1 s start, the 1 hour cap and the unlimited attempts.
