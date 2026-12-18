---
packages:
  "@streamsy/core": minor
  "@streamsy/storage": minor
  "@streamsy/http": minor
  "@streamsy/cloudflare": minor
  "@streamsy/projection": minor
---

## Trim a JSON or bytes stream

The handle of a JSON or bytes stream has two new methods that remove old messages. `trim({ through })` removes the messages at or before the offset `through`. `compact({ through, replace })` also stores the messages that `replace` returns in their place.

```ts
yield * weather.trim({ through });

// Keep some of the old messages.
yield * jobs.compact({ through, replace: Stream.filter(({ item }) => item.kind === "finished") });
```

`replace` gets each old message as a `Stored` value with its `item` and `offset`. A `Stored` value that it returns is copied byte for byte, and `{ item }` is a new message. `replace` can run more than once, so it must have no side effects. Streamsy has no rule for the age of a message: your application chooses `through`. [Trim](https://streamsy.dev/docs/streams/trim) shows a fold that finds it from a time in the messages.

A reader that is behind the cut gets `OffsetGone`, and starts again from `"-1"` with the messages that are left. A stream that has a fork, or is one, cannot be trimmed, and a trimmed stream cannot be forked. Over `RemoteStreams` both methods fail with `NotSupported`, so call them in the process that owns the storage.

**Do these two things before the first trim:**

- **Update all clients to a version that knows `OffsetGone`.** An older client reports the HTTP `410` as `StreamGone`, as if the stream were deleted.
- **Update every process that opens the database.** This release upgrades the storage schema to version 4 on SQLite and Postgres and version 5 on MySQL, when it first opens the database and also if you never trim. Older Streamsy versions refuse to open the upgraded database, so you cannot go back to one without a backup.

Other changes:

- **Projections:** set `onOffsetGone: { weather: "restart" }` on a declaration to read that input from `"-1"` again after a trim. The slice then has `from: "-1"`, and the state stays. The default, `"fail"`, stops the binding with `HistoryUnavailable`. See [Inputs behind a trim](https://streamsy.dev/docs/projections/run#inputs-behind-a-trim).
- **Remote triggers:** a trigger stream that was trimmed no longer stops its trigger. The trigger logs a warning and reads from the start again.
- **HTTP caching:** a catch-up read from the start now has `cache-control: private, no-cache`, or `public, no-cache`, in place of `max-age=60`. A cache asks the server with the `etag` first. Other pages keep their times.
- **WebSocket:** a live socket that is behind a trim closes with `4100`, and the client gets `OffsetGone` from its next read.

**Breaking change:** this affects only code that implements the protocol or storage itself. A custom `Writer` must add `trim` and `replace`, and both can fail with `NotSupported`. A custom `StorageShape` must store the new optional field `horizon` of a stream record. In `ReplacePrefix` it must check `expectedHorizon`, and set or clear `horizon`. See [Replace a prefix](https://streamsy.dev/docs/storage/adapter#replace-a-prefix).
