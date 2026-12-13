---
packages:
  "@streamsy/core": patch
---

## A read can leave a sliding TTL alone

`ReadOptions` and `ReadNextOptions` take `touch?: boolean`. It defaults to `true`, so a read still renews a stream created with `ttlSeconds`, as the Durable Streams protocol asks. With `touch: false` the read observes the stream: it does not move `expiresAt` and commits nothing.

```ts
const page = reader.read(id, { offset, touch: false });
const next = reader.readNext(id, { offset, cursor, touch: false });
```

No code changes are needed. Reads without the option behave as before.
