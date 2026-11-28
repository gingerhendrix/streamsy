---
packages:
  "@streamsy/core": minor
---

## Answer a confirmation token from core

Use `Streamsy.token(address, appendResult)` after an append to answer `{ stream, offset }`, and `Streamsy.Token` to declare it in a response schema. A server no longer needs `@streamsy/sync` to answer the token that a sync client waits for. See [Confirm a write](https://streamsy.dev/docs/sync#confirm-a-write).
