---
packages:
  "@streamsy/projection": patch
---

## A unit records the generation outputs its binding owns

A unit now writes a route record for each exclusively owned generation output of its binding, routed or not, under the existing route record keys. The transaction write path writes them in the first unit's transaction, after the stale-route forget, so they stay live. The producer write path writes each one when a pin first claims the output. A binding that ran before this release gets its records on its next unit. `Projection.retire` uses these records as well as the declared address, so it also finds a stream that an earlier route of the output named. No stored key or format changes.
