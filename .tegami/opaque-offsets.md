---
packages:
  "group:streamsy": minor
---

## Branded, opaque offsets that round-trip from any Durable Streams server

**Breaking change:** Every read and write result now types its position as the `Offset` brand, and the read and write options take it back. The remote client accepts the offsets of any Durable Streams server, not only Streamsy's format.

- **`Offset` is opaque:** It accepts any non-empty string except the read sentinels `-1` and `now`. Compare offsets of one stream with `compare`, but do not parse them. The remote client no longer rejects a `stream-next-offset` that is not in Streamsy's `16_16` digit format.
- **`StreamsyOffset`:** The format that Streamsy storage issues. It carries both brands, so it is an `Offset`. Storage records, `ZERO_OFFSET` and `MessageWindow` use it, and a Streamsy server still answers an offset that it did not issue with `InvalidReadRequest` or a 400. A storage adapter or test that builds records with `Offset.make` must use `StreamsyOffset.make`.
- **Branded results:** `ReadResult.nextOffset`, `ReadNextResult`, `HeadResult.nextOffset`, `CreateResult.nextOffset`, `AppendResult.offset`, `Batch.offset`, `LiveBatch`, `Collected.offset`, `Folded.offset`, `Decided.offset`, `FrontierBatch.offset`, and the offset fields of `StreamClosed` and `OffsetMismatch` are `Offset`. Code that reads them as `string` is unaffected. Pass `OffsetMismatch.actual` straight back as `expectedOffset`.
- **`StartOffset` inputs:** The `offset` option of `read`, `collect`, `fold`, `follow` and `readNext`, and of `StreamAddress.reset`, `snapshotStart` and `snapshotEnd`, is a `StartOffset`: `"-1" | "now" | Offset`. `expectedOffset` is an `Offset`. `ReadOptions` and `ReadNextOptions` are `readonly`. A string such as `"tail"` no longer compiles.

| Before                                                    | After                                                           |
| --------------------------------------------------------- | --------------------------------------------------------------- |
| `read(params, { offset: savedCursor })` with a `string`   | Decode first: `Schema.decodeUnknownEffect(Offset)(savedCursor)` |
| `append(params, items, { expectedOffset: "..." })`        | `expectedOffset` takes an `Offset` from a result                |
| `Offset.make(...)` for a storage record                   | `StreamsyOffset.make(...)`                                      |
| `ZERO_OFFSET: Offset`                                     | `ZERO_OFFSET: StreamsyOffset`, which is still an `Offset`       |
| `new OffsetMismatch({ id, expected: "a", actual: "b" })`  | Pass `Offset` values: `Offset.make("a")`                        |
| Remote client rejects a non-Streamsy `stream-next-offset` | Remote client accepts any non-empty, non-sentinel offset        |

```ts
import { Effect, Schema } from "effect";
import { Offset } from "@streamsy/core";

// Before
const page = notes.collect({}, { offset: savedCursor });

// After: a stored cursor enters through a decode that does not throw
const page = Schema.decodeUnknownEffect(Offset)(savedCursor).pipe(
  Effect.flatMap((offset) => notes.collect({}, { offset })),
);
```

See [Ids and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets) and [Start offset](https://streamsy.dev/docs/streams/read#start-offset).
