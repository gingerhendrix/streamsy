---
packages:
  "@streamsy/core": minor
  "@streamsy/http": minor
  "@streamsy/projection": minor
---

## `"-1"` is the start of a stream for appends and trigger cursors

Pass `expectedOffset: "-1"` to append only if nothing was ever appended to the stream. Over HTTP, send `Stream-Expected-Offset: -1`. You no longer need `ZERO_OFFSET` for this.

```ts
yield * orders.append([{ type: "opened" }], { expectedOffset: "-1" });
```

If the stream already has an append, the call fails with `OffsetMismatch` and writes nothing. The zero offset still works as an `expectedOffset`. `"now"` is not an expected offset: HTTP answers 400, and an untyped in-process call fails with `InvalidAppendRequest`.

A projection trigger is at `"-1"` before its first read, and `registry.rescan` resets it to `"-1"`. A cursor that an older version saved as the zero offset still works, so an upgrade needs no change. An older version cannot read a saved `"-1"`. If you go back to one after a rescan, that trigger fails until you upgrade again.

**Breaking change:** `OffsetMismatch.expected` and `AppendOptions.expectedOffset` are now `InputOffset`, which is `Offset | "-1"`. Code that reads `expected` as an `Offset` must handle `"-1"`.

Upgrade the server before a client that sends `"-1"` through `RemoteStreams`. A server on 0.20 or older answers it with 400.

See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes).
