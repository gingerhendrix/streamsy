---
packages:
  "@streamsy/core": minor
---

## Read a subset of State collections

**Breaking change:** Typed State readers now skip well-formed changes to collections they do not declare. `read` and `follow` still yield the new `nextOffset` if every change in the batch is skipped.

Set `strict: true` in the State declaration or address options to keep failing these reads with `DecodeFault`. See [Read and fold rows](https://streamsy.dev/docs/streams/durable-state#read-and-fold-rows).
