---
packages:
  "group:streamsy": minor
---

## Read batches by `offset`, flatten them with `Batch.items`, and read once with `readNext`

**Breaking change:** Every result of a stream handle now names its position `offset`. `Batch.nextOffset` is renamed to `Batch.offset`, to match `Collected`, `Folded`, `Decided`, `FrontierBatch` and `AppendResult`. `HeadResult.nextOffset` and `CreateResult.nextOffset` are renamed to `offset` too, so the results of `head()`, `create()` and `fork()` follow the same rule. Pass any of them back as `offset` to read on, or as `expectedOffset` to write. Only the protocol read results `ReadResult` and `ReadNextResult`, which adapter authors and HTTP code see, keep `nextOffset`. The HTTP header is still `stream-next-offset`.

**Breaking change:** `session` is renamed to `readNext` on stream services and on the `Streams` namespace, and it now decodes. It returns a `LiveBatch<A>`: a `Batch<A>` with the `cursor` to send back and `timedOut`. It fails with `FollowFailure`, like `follow`. A State reader skips changes to undeclared collections, as `follow` does. For the raw bytes, use `StreamsReader.readNext` from `@streamsy/core/protocol`.

**Breaking change:** `Streams.items` is removed. Import `Batch` from `@streamsy/core` and use `Batch.items` to flatten a stream of batches into its items.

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
