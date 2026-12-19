---
subject: Trim and compact streams
packages:
  "@streamsy/core": minor
  "@streamsy/storage": minor
  "@streamsy/http": minor
  "@streamsy/cloudflare": minor
  "@streamsy/projection": minor
---

## Compact a Durable State stream

The handle of a `Streamsy.state` declaration gains `compact({ through })`. It removes the messages at or before `through` and stores a snapshot of the live rows at that offset in their place, so a State stream does not need to keep every historical change forever.

```ts
const { offset } = yield * workspace.head();
const { removed } = yield * workspace.compact({ through: offset });
```

A compact sets the stream's trim point, just as a trim does. A reader behind `through` receives `OffsetGone`, and a read from `"-1"` receives the snapshot followed by newer messages, yielding the same rows as the full history. Readers at or past `through` see no disruption. A `StateTable`, its runner, and a `@streamsy/sync` replica restart from `"-1"` automatically. A projection input stops with `HistoryUnavailable` unless `onOffsetGone` restarts it.

Appends can continue during a compact, and a repeated call covering the same offset removes nothing (`removed: 0`). `compact` works on every storage host. It fails with the new error `InvalidTrimRequest` when `through` is not a message offset, when a snapshot is open at `through`, or when the stream is a fork or has forks. Forking a compacted stream fails with `CreateConflict`. Over `RemoteStreams`, `compact` fails with `NotSupported`, so call it in the process that owns the storage.

Keep these rules in mind before running your first compact in production (see [Compact](https://streamsy.dev/docs/streams/compact)):

- Update every client to a 0.21 version that handles `OffsetGone` first, and expose `stream-earliest-offset` in browser CORS policies.
- Let every trigger reading a frontier stream pass `through` before compacting that stream.
- A `txid` survives only for the last write of each live row.
- A handler that counts changes, was behind `through`, and restarts sees the snapshot rows as new upserts.
- A SQLite file shrinks only after a `VACUUM`. On Postgres, run `ANALYZE` after a large import and before the first compact. On Durable Objects, compact in steps of about 100,000 messages and keep streams under about 300,000 live rows.

## Trim or custom-compact JSON, bytes, and custom streams

Non-State stream handles (JSON, bytes, and `Streamsy.custom`) gain two methods to remove old messages: `trim({ through })` removes all messages at or before `through`, and `compact({ through, replace })` stores the messages returned by `replace` in their place.

```ts
yield * weather.trim({ through });

// Keep only finished job messages.
yield * jobs.compact({ through, replace: Stream.filter(({ item }) => item.kind === "finished") });
```

`replace` receives each old message as a `Streamsy.Stored` value carrying `item` and `offset`. Returning that `Streamsy.Stored` value copies the message byte for byte in storage, while returning `{ item }` writes a new message. `replace` can run more than once if another trim or compact commits first, so it must have no side effects. Streamsy does not define message age, so your application chooses `through`. [Trim](https://streamsy.dev/docs/streams/trim) shows a fold that tracks daily cutoffs from timestamps in messages.

A reader behind the cut receives `OffsetGone` and starts again from `"-1"`. A stream that is a fork or has forks cannot be trimmed, and a trimmed stream cannot be forked. Over `RemoteStreams`, both `trim` and `compact` fail with `NotSupported`, so call them in the process that owns the storage.

## Reader, projection, `StateTable`, and transport behavior

- **Projections:** Set `onOffsetGone: { weather: "restart" }` on a declaration to read that input from `"-1"` again after a trim or compact. The slice then has `from: "-1"`, and saved fold state stays. The default (`"fail"`) stops the binding with `HistoryUnavailable`. See [Inputs behind a trim](https://streamsy.dev/docs/projections/run#inputs-behind-a-trim).
- **Pinned retries:** A projection retrying a pinned unit fails with `RangeUnreproducible` when a trim or compact removed messages of that unit. A unit starting at an offset detects this through `OffsetGone`. A unit starting at `"-1"` checks the input's trim point stored on the pin (earlier pins without it still load). An input over `RemoteStreams` carries no trim point, so the retry cannot always detect the compact. Let pending units settle before you compact their input.
- **`StateTable` snapshots:** A `StateTable` runner unit that reads a `reset` (from a compact or appended by your application) now applies the rest of the stream in the same transaction, matching `table.sync()`. Readers transition from the old rows to the current rows in one step and never see partial snapshot rows. That transaction is longer when many messages follow the `reset`, and `table.offset()` can be ahead of the runner's checkpoint until the runner reads the same messages.
- **Remote triggers:** A remote trigger whose trigger stream was trimmed logs a warning and reads from `"-1"` instead of stopping.
- **HTTP caching:** Catch-up reads from the start now return `cache-control: private, no-cache` (or `public, no-cache`) instead of `max-age=60`, so caches revalidate with `etag`. Other pages keep their cache lifetimes.
- **WebSockets:** A live socket behind a trim or compact closes with `4100`, and the client gets `OffsetGone` on its follow-up HTTP read.

## Protocol and storage adapter changes

**Breaking change:** This affects only code that implements the protocol or a storage adapter directly.

- A custom `Writer` must add `compact`, `trim`, and `replace`. Each can fail with `NotSupported`.
- A custom `StorageShape` must store the optional `horizon` field on stream records, handle the new `ReplacePrefix` operation in `mutate` (checking `expectedCreatedAt` and `expectedHorizon`, and setting `horizon` to the trim point of `through`), and add the new cases to exhaustive matches on `Operation`, `OperationResult`, and `MutationRejected.reason`.

See [Replace a prefix](https://streamsy.dev/docs/storage/adapter#replace-a-prefix).
