---
subject: Reading batches and offsets
packages:
  "group:streamsy": minor
---

## Read batches by `offset`, flatten with `Batch.items`, and read once with `readNext`

**Breaking change:** Every stream handle result now names its position `offset`. `Batch.nextOffset`, `HeadResult.nextOffset` and `CreateResult.nextOffset` (from `create()` and `fork()`) are renamed to `offset`, matching `Collected`, `Folded`, `Decided`, `FrontierBatch` and `AppendResult`. Pass any of them back as `offset` to read on, or as `expectedOffset` to write.

Protocol read results (`ReadResult` and `ReadNextResult`) used by adapters and HTTP code keep `nextOffset`, and the HTTP header stays `stream-next-offset`.

**Breaking change:** `session` is renamed to `readNext` on stream handles and on `Streams`, and it now decodes items. It returns `LiveBatch<A>` (a `Batch<A>` plus `cursor` and `timedOut`) and fails with `FollowFailure`, like `follow`. State readers skip changes to undeclared collections, as `follow` does. Use `StreamsReader.readNext` from `@streamsy/core/protocol` for raw bytes.

**Breaking change:** `Streams.items` is removed. Import `Batch` from `@streamsy/core` and pipe into `Batch.items` to flatten a stream of batches into items.

| Before                                                | After                                                |
| ----------------------------------------------------- | ---------------------------------------------------- |
| `batch.nextOffset`                                    | `batch.offset`                                       |
| `(yield* notes.head({})).nextOffset`                  | `(yield* notes.head()).offset`                       |
| `created.nextOffset` from `create` or `fork`          | `created.offset`                                     |
| `notes.session({}, { offset, cursor })`               | `notes.readNext({ offset, cursor })`                 |
| `journal.session(params, { offset, cursor })`         | `journal.at(params).readNext({ offset, cursor })`    |
| `Streams.session(address, options)`                   | `Streams.readNext(address, options)`                 |
| `ReadNextResult` from `session`, with `messages`      | `LiveBatch<A>` from `readNext`, with decoded `items` |
| `previous.nextOffset` from `session`                  | `previous.offset` from `readNext`                    |
| `Streams.items` from `@streamsy/core/protocol`        | `Batch.items` from `@streamsy/core`                  |
| `Stream.flatMap((b) => Stream.fromIterable(b.items))` | `Batch.items`                                        |

```ts
// Before
const texts = notes.follow({}).pipe(Stream.flatMap((batch) => Stream.fromIterable(batch.items)));
const next = notes.session({}, { offset: previous.nextOffset, cursor: previous.cursor });

// After
import { Batch } from "@streamsy/core";

const texts = notes.follow().pipe(Batch.items);
const next = notes.readNext({ offset: previous.offset, cursor: previous.cursor });
```

See [Read](https://streamsy.dev/docs/streams/read), [Read next](https://streamsy.dev/docs/streams/read#read-next) and [`Batch`](https://streamsy.dev/docs/reference/core/toolkit#batch).

## Branded, opaque offsets that round-trip from any Durable Streams server

**Breaking change:** Every read and write result now types its position with the `Offset` brand, and read and write options accept `StartOffset` or `Offset`. The remote client accepts offsets from any Durable Streams server, not only Streamsy's `16_16` digit format.

- **`Offset` is opaque:** It accepts any non-empty string except the read sentinels `-1` and `now`. Compare offsets of one stream with `compare` instead of parsing them. The remote client accepts any non-empty, non-sentinel `stream-next-offset`.
- **`StreamsyOffset`:** The format that Streamsy storage issues, carrying both brands so it is also an `Offset`. Storage records, `ZERO_OFFSET` and `MessageWindow` use it, and a Streamsy server still rejects an unknown offset with `InvalidReadRequest` or HTTP 400. Storage adapters and tests building records must use `StreamsyOffset.make` in place of `Offset.make`.
- **Branded results:** `ReadResult.nextOffset`, `ReadNextResult`, `HeadResult.offset`, `CreateResult.offset`, `AppendResult.offset`, `Batch.offset`, `LiveBatch`, `Collected.offset`, `Folded.offset`, `Decided.offset`, `FrontierBatch.offset` and the offset fields of `StreamClosed` and `OffsetMismatch` are `Offset`. Code reading them as `string` is unaffected. Pass `OffsetMismatch.actual` directly as `expectedOffset`.
- **`StartOffset` inputs:** The `offset` option of `read`, `collect`, `fold`, `follow`, `readNext`, `DurableState.reset`, `snapshotStart`, `snapshotEnd` and `changes` takes `StartOffset` (`"-1" | "now" | Offset`). `expectedOffset` takes `Offset`, and `ReadOptions` and `ReadNextOptions` are `readonly`. Arbitrary strings such as `"tail"` no longer compile, so decode stored string cursors with `Offset` first.
- **Frontier offsets:** `FrontierItem.Dirty.from` is `StartOffset` and `Dirty.offset` is `Offset`, so `handle.read({ offset: from })` compiles with no decode. The `cursors` map of `followFrontier` and `frontierActions` holds `Offset` values. A frontier row whose `offset` is not a valid `Offset` (such as an empty string) produces no `Dirty`.

| Before                                                      | After                                                                    |
| ----------------------------------------------------------- | ------------------------------------------------------------------------ |
| `read(params, { offset: savedCursor })` with a `string`     | Decode first: `Schema.decodeUnknownEffect(Offset)(savedCursor)`          |
| `append(params, items, { expectedOffset: "..." })`          | `expectedOffset` takes an `Offset` from a result                         |
| `Offset.make(...)` for a storage record                     | `StreamsyOffset.make(...)`                                               |
| `ZERO_OFFSET: Offset`                                       | `ZERO_OFFSET: StreamsyOffset`, which is still an `Offset`                |
| `new OffsetMismatch({ id, expected: "a", actual: "b" })`    | Pass `Offset` values: `Offset.make("a")`                                 |
| `DurableState.changes(address, { offset: "s:1" }, entries)` | `DurableState.changes(address, entries, { offset: Offset.make("s:1") })` |
| `cursors: Map<StreamId, string>` for `followFrontier`       | `cursors: Map<StreamId, Offset>`                                         |
| Remote client rejects a non-Streamsy `stream-next-offset`   | Remote client accepts any non-empty, non-sentinel offset                 |

```ts
import { Effect, Schema } from "effect";
import { Offset } from "@streamsy/core";

// Before
const page = notes.collect({}, { offset: savedCursor });

// After: decode a stored cursor without throwing
const page = Schema.decodeUnknownEffect(Offset)(savedCursor).pipe(
  Effect.flatMap((offset) => notes.collect({ offset })),
);
```

See [Ids and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets), [Start offset](https://streamsy.dev/docs/streams/read#start-offset) and [Consume a frontier stream](https://streamsy.dev/docs/streams/frontier#consume).
