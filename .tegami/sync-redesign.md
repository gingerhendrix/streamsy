---
packages:
  "group:streamsy": minor
---

## `@streamsy/sync` redesign: one breaking release

**Breaking change:** `@streamsy/sync` breaks its 0.19.0 API once, in this release. Every breaking change to sync is listed in this note, so a migration from 0.19.0 is one pass. The fixes that change no type are in the separate `@streamsy/sync` fixes note.

### Public types and exports

**Breaking change:** the second type parameter of `Sync.Mutation` is now the refusal type, and `Sync.Settled`, `Sync.Token`, `Sync.token` and `Live.Result` are removed. Each removed name is a compile error with one fix.

| 0.19.0                                                                                                            | Now                                                                                                                            |
| ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `Sync.Mutation<A, E, R>`, where `E` is the error type of `send`                                                   | `E` is the type of the `error` schema. `send` may fail with anything. `mutate` fails with `E \| Sync.MutateError`              |
| `Sync.mutation<C, E, R>(...)` with `E` as the `send` error                                                        | `E` is the `error` schema. Inference from the definition does not change, so only code that names `E` changes                  |
| `Sync.Mutation.error: Schema.Top`                                                                                 | `Schema.Schema<E>`. A `Sync.Mutation` built by hand needs an `error` schema of its refusal type                                |
| `Sync.Settled`                                                                                                    | `void`                                                                                                                         |
| `Sync.Token`, `Sync.token`                                                                                        | `Frontier.Token`, `Frontier.token` from `@streamsy/core`, which 0.19.0 already exports                                         |
| `Live.Result<Row>`                                                                                                | `Sync.Result<ReadonlyArray<Row>>`                                                                                              |
| `Result.offsets: Readonly<Record<string, string>>`                                                                | `Readonly<Record<string, InputOffset>>`, the type of `Commit.offsets`. A fake `Result` in a test needs `Offset.make` or `"-1"` |
| `Sync.Txid` was a schema only                                                                                     | `Sync.Txid` is also the type of a `Txid` confirmation                                                                          |
| `Answer`, `ArgCodecs`, `Args`, `Collections`, `ReaderView`, `Rows`, `TxParams`, `Views`, `ViewSpec` were internal | Exported as types on `Sync`, so an adapter for another UI framework can name every type in a `Sync` signature                  |

```ts
// 0.19.0
import { Sync } from "@streamsy/sync";

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  send: (args, { txid }) =>
    post(args, txid).pipe(Effect.flatMap(HttpClientResponse.schemaBodyJson(Sync.Token))),
});

// mutate's error type listed the HttpClientError of send, which it can never fail with.
const run: Effect.Effect<Sync.Settled, HttpClientError | Sync.Failure> = engine.mutate(save, args);

// Now
import { Frontier } from "@streamsy/core";
import { Sync } from "@streamsy/sync";

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  send: (args, { txid }) =>
    post(args, txid).pipe(Effect.flatMap(HttpClientResponse.schemaBodyJson(Frontier.Token))),
});

// The error is the refusal type (never here) or a Sync.MutateError class.
const run: Effect.Effect<void, Sync.MutateError> = engine.mutate(save, args);
```

### Error classes

**Breaking change:** `Sync.Failure` and its tag `"SyncFailure"` are removed. Each failure now has its own class, exported at the top level of `@streamsy/sync` and `@streamsy/sync/testing` beside `Sync`, or is a defect. Each class is a `Schema.TaggedError` with a `message` and an `isRetryable` getter:

- `SyncClosed`: the engine's scope closed.
- `SyncStreamFault { stream, reason }`: a follower ended with a typed error. `reason` is the core error that ended it: `StreamNotFound`, `StreamGone`, `InvalidReadRequest`, `NotSupported`, `DecodeFault`, `StorageFault` or `TransportFault`. `isRetryable` is `isRetryableFault(reason)`.
- `MutationOutcomeUnknown { mutation, txid, attempts, cause }`: `send` failed with an error that is not a refusal, and `retry.while` rejected it or the retries ran out. `cause` is the last error. The server may have applied the write.
- `MutationUnconfirmed { mutation, txid, streams }`: the server accepted the write, and its confirmation did not reach `streams` within `confirmTimeout`, or a stream in `streams` closed first. See "Confirmation lifecycle and `send` retry" below.

`InvalidStreamParams` from `@streamsy/core` and `ViewDataFault` from `@streamsy/views` pass through.

**Breaking change:** the engine's error types name the classes:

- `engine.entry` fails with `Sync.EntryError`, `SyncClosed | InvalidStreamParams`. It used to succeed after the engine closed, with a handle whose `key` was `""`, and to die on an argument that cannot form a stream id, such as `"a/b"`.
- `EntryHandle.results` fails with `Sync.ResultError`, `SyncClosed | SyncStreamFault | ViewDataFault`. `engine.watch` fails with both unions.
- `engine.mutate` fails with `E | Sync.MutateError`, where `Sync.MutateError` is `SyncClosed | InvalidStreamParams | SyncStreamFault | MutationOutcomeUnknown | MutationUnconfirmed`.
- `Live.Query` and `Live.Mutation` use the class unions as their Effect UI error schemas, and compare each error by reference.

**Breaking change:** a State missing from `Sync.layer`, and a confirmation token that a written replica can never confirm, are defects. Only a code change fixes them.

**Breaking change:** a mutation whose `optimistic` throws on its first run is not sent. A `tx.at` params value that cannot form a stream id fails `mutate` with `InvalidStreamParams`, and any other throw is a defect. A replay that throws still writes nothing, and the engine now logs it once for the mutation with `Effect.logError` in place of setting `lastFailure` on every replay.

**Breaking change:** when the engine closes, the open `results` streams of held entries fail with `SyncClosed`. They used to end without an error, which Effect UI treats as a defect for a query with no first result. An entry that its last holder released still ends without an error. A waiting `mutate` fails with `SyncClosed`, and later calls fail with it.

**Breaking change:** `Status.lastFailure` is a `Sync.FailureRecord { seq, at, error, query }`. `seq` is the `seq` of the commit that recorded it, so a larger `seq` is a newer failure, and `at` is in epoch milliseconds. `error` is a `SyncStreamFault`, a `MutationOutcomeUnknown`, a `MutationUnconfirmed` or a `ViewDataFault`, and `query` names the query of a `ViewDataFault`. A query's `ViewDataFault` is now recorded. A defect and a refusal are not. `Live.Status` decodes the record. The `Instrumentation.onOptimisticFailure` event has `cause`, the thrown value, in place of `failure`, and fires once for each mutation.

Each 0.19.0 `Sync.Failure` maps to a class or a defect by its `reason` text:

| 0.19.0 `reason`                                                            | Now                                                                                                                                                                               |
| -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Sync engine is closed`                                                    | `SyncClosed`. `entry` fails itself, in place of returning a handle whose `results` fail                                                                                           |
| `State <key> is missing from Sync.layer`                                   | A `RangeError` defect whose message names the State and `Sync.layer`, from `entry` or from the first run of `optimistic`                                                          |
| `Follower failed for <stream>`                                             | `SyncStreamFault { stream, reason }` for a typed error. A follower defect is a defect in the affected results and `mutate` calls, logged with `Effect.logError`, and not recorded |
| `Mutation <name> answered a token for <streams>, which ... cannot confirm` | A defect on the `mutate` caller. The rows still revert                                                                                                                            |
| `Optimistic update for mutation <name> threw`                              | First run: `InvalidStreamParams` or a defect on `mutate`, and nothing is sent. Replay: logged once, not recorded                                                                  |
| `Unknown outcome for mutation <name> after retries`                        | `MutationOutcomeUnknown { mutation, txid, attempts, cause }`                                                                                                                      |
| `Send failed for mutation <name>`, `send` died                             | A defect on the `mutate` caller                                                                                                                                                   |
| `Send failed for mutation <name>`, `send` interrupted                      | `SyncClosed`. Only the engine's close interrupts the `send` fiber                                                                                                                 |
| `Query <key> failed in its local circuit`                                  | `ViewDataFault`, passed through. A `ViewClosed` is `SyncClosed` while the engine closes and a defect otherwise. A defect stays a defect                                           |

| 0.19.0                                                                 | Now                                                                                                                    |
| ---------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `Sync.Failure`, `Schema.is(Sync.Failure)`, `failure.reason`            | `SyncClosed`, `SyncStreamFault`, `MutationOutcomeUnknown`, `MutationUnconfirmed`, matched by tag. Show `error.message` |
| `Schema.is(StreamNotFound)(failure.cause)`                             | `Schema.is(SyncStreamFault)(error) && Schema.is(StreamNotFound)(error.reason)`                                         |
| `status.lastFailure: Sync.Failure \| undefined`, compared by reference | `status.lastFailure: Sync.FailureRecord \| undefined`, compared by `seq`                                               |
| `entry` after close: a handle with `key: ""`                           | `entry` fails with `SyncClosed`                                                                                        |
| Open `results` at engine close: the stream ends                        | The stream fails with `SyncClosed`                                                                                     |
| A throwing first `optimistic` run: no rows, `send` still runs          | No rows, nothing sent, `mutate` fails                                                                                  |

```ts
// 0.19.0
import { StreamNotFound } from "@streamsy/core";
import { Sync } from "@streamsy/sync";

const readError = (failure: Sync.Failure) =>
  Schema.is(StreamNotFound)(failure.cause)
    ? `Input stream ${failure.cause.id} is missing`
    : failure.reason;

// Now
import { StreamNotFound } from "@streamsy/core";
import { Sync, SyncStreamFault } from "@streamsy/sync";

const readError = (failure: Sync.EntryError | Sync.ResultError) =>
  Schema.is(SyncStreamFault)(failure) && Schema.is(StreamNotFound)(failure.reason)
    ? `Input stream ${failure.reason.id} is missing`
    : failure.message;

const saved = engine.mutate(save, args).pipe(
  Effect.catchTags({
    MutationOutcomeUnknown: () => Effect.succeed("Could not save. Check and try again."),
    MutationUnconfirmed: () => Effect.succeed("Saved. It is not visible here yet."),
    SyncStreamFault: (fault) => Effect.succeed(fault.isRetryable ? "Try again." : "Reload."),
  }),
);
```

### Confirmation lifecycle and `send` retry

**Breaking change:** every pending mutation now ends. A mutation in state `sent` waits at most `confirmTimeout` for its confirmation, 30 seconds by default, in wall-clock time. Then its optimistic rows revert, `status.lastFailure` records the error, and `mutate` fails with `MutationUnconfirmed`. If a held stream, one that holds a segment the mutation read or wrote, is offline when the limit arrives, a new limit starts when that stream is back. A stream that closes ends the mutations that wait on it the same way, and a mutation that writes to a closed stream fails after one confirmation pass. Set `confirmTimeout: Duration.infinity` on `Sync.layer` or on a mutation to wait with no limit, as 0.19.0 did.

**Breaking change:** the engine retries only the `send` errors that the mutation's `retry.while` accepts. The default is `isRetryableFault` from `@streamsy/core`. An `HttpClientError` has no `isRetryable`, so a `send` built on `HttpClient` is no longer retried unless it passes `retry: { while: HttpClient.isTransientError }`. Any other error that is not a refusal ends the mutation at once with `MutationOutcomeUnknown` and `attempts: 1`. A refusal is never retried.

**Breaking change:** `Options.retry.send` is a `Sync.SendRetry`, `{ while?, schedule? }`. A bare `Schedule` no longer compiles.

| 0.19.0                                                              | Now                                                                                                                       |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| A mutation in state `sent` waits for its confirmation with no limit | `confirmTimeout`, default 30 seconds of wall-clock time, then `MutationUnconfirmed`. `Duration.infinity` waits            |
| A mutation on a stream that closes waits forever                    | `MutationUnconfirmed`. `StreamStatus.closed` is true, and the entries keep their final rows                               |
| Every `send` error that is not a refusal is retried 5 times         | Only the errors that `retry.while` accepts. Default `isRetryableFault`. Others fail at once with `MutationOutcomeUnknown` |
| `Options.retry.send: Schedule.Schedule<unknown>`                    | `Options.retry.send: Sync.SendRetry`, `{ while?, schedule? }`. Also `retry` on each mutation                              |
| `send(args, { txid })`                                              | `send(args, { txid, attempt })`, a `Sync.SendContext`. `attempt` is `1` for the first                                     |
| `send` resources live until the `Live.Mutation` layer closes        | Each attempt runs in its own scope. `send` may require `Scope.Scope`                                                      |
| `StreamStatus { id, offset, caughtUp }`                             | Adds `closed`                                                                                                             |
| `PendingStatus { txid, mutation, state, age }`                      | Adds `sentAt`, the epoch milliseconds of the answer                                                                       |
| `Live.Mutation({ args, error, optimistic })`                        | Also takes `retry` and `confirmTimeout`                                                                                   |

```ts
// 0.19.0
const engine = Sync.layer({
  streams,
  retry: { send: Schedule.exponential("200 millis") },
});

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  // A 400 or a body that fails to decode was posted again 5 times.
  send: (args, { txid }) => post(args, txid),
});

// Now
const engine = Sync.layer({
  streams,
  retry: { send: { schedule: Schedule.exponential("200 millis") } },
  confirmTimeout: "1 minute",
});

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  // Retry a transport error, a timeout, and 408, 429, 500, 502, 503 and 504, with the same txid.
  retry: { while: HttpClient.isTransientError },
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  send: (args, { txid, attempt }) => post(args, txid, attempt),
});

class SaveNote extends Live.Mutation<SaveNote>()("Notes/Save", {
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  retry: { while: HttpClient.isTransientError },
  confirmTimeout: Duration.infinity,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
}) {}
```

### Several confirmations

**Breaking change:** a mutation that answers several confirmations now waits for every one of them. No type changes. 0.19.0 confirmed early: with several `Sync.Txid` values the first change that carried any one of them confirmed the write, and a token whose stream had no frontier row on the replica was skipped. Now a mutation is confirmable when each confirmation is reached on one or more of the replicas it read or wrote, and a written replica's rows stay optimistic until then and until that replica reached one or more of the confirmations. A confirmation that no replica of the mutation can reach now ends in `MutationUnconfirmed` after `confirmTimeout`. A server must answer only tokens for streams that the client can observe.

A mutation whose `optimistic` reads and writes no stream holds no segment, so it confirms at once when `send` answers, whatever the answer, as in 0.19.0.

| 0.19.0                                                                                       | Now                                                                                                                   |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Answer `[Txid a, Txid b]`: the change with `a` confirms, and the optimistic row for `b` goes | The mutation stays pending with both rows shown until the change with `b` arrives                                     |
| Two tokens over two replicas: each replica drops its rows when its own token is reached      | Each replica keeps its rows until both tokens are reached. The overlay row masks an identical confirmed row meanwhile |
| A token for a stream that no replica of the mutation knows is skipped                        | The mutation waits for it and ends in `MutationUnconfirmed` after `confirmTimeout`                                    |
| A segment that was only read drops at the answer                                             | It drops when the mutation is confirmable                                                                             |
| One token or one `Txid`                                                                      | Unchanged                                                                                                             |

```ts
const move = Sync.mutation({
  name: "move-card",
  args: { card: Schema.String, from: Schema.String, to: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { card, from, to }) => {
    tx.at(Board, { board: from }).card.delete(card);
    tx.at(Board, { board: to }).card.upsert({ id: card, board: to });
  },
  // 0.19.0 confirmed when the first of these changes arrived. Now it waits for both.
  send: (args, { txid }) =>
    post(args, txid).pipe(
      Effect.as([Sync.Txid.make({ txid: `${txid}:from` }), Sync.Txid.make({ txid: `${txid}:to` })]),
    ),
});
```

### Scoped `entry`, `settled` and status

**Breaking change:** `engine.entry` now acquires the entry in the caller's scope, and its type requires `Scope.Scope`. The scope's finalizer releases the entry, once. `EntryHandle.release` is removed. `engine.watch` is `entry` and its `results` as one stream, and holds the entry for the stream's scope, as before.

**Breaking change:** `engine.settled` is removed from `Sync.Engine`. Tests import `Sync` from `@streamsy/sync/testing` and run `yield* Sync.settled`. It needs the new `Sync.MemoryHost` service, which only `Sync.layerMemory` and `Live.layerMemory` provide, so it does not compile against `Sync.layer`. A test on `Sync.layer` that waited for "no transition running" takes an element of `engine.statusChanges`.

**Breaking change:** `PendingStatus.age` is removed. `PendingStatus.startedAt` is the epoch milliseconds when `mutate` started, so a status no longer changes with the clock, and two reads of `engine.status` between commits are equal. Compute the age from `startedAt`.

**Breaking change:** `StreamStatus` gains `online` and `failure`. A test fake that builds a `StreamStatus` needs them. `Status.online` is true when every stream is online.

`engine.statusChanges` is new. It emits the current status, then each status that differs from the last, and subscribes under the transition lock, so it misses no change. `Live.Status` uses it, and `Live.Query` uses `engine.watch`.

| 0.19.0                                                       | Now                                                                                                           |
| ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `engine.entry(query, args): Effect<EntryHandle, EntryError>` | `Effect<EntryHandle, EntryError, Scope.Scope>`. Closing the scope releases the entry                          |
| `EntryHandle { key, results, current, release }`             | `EntryHandle { key, results, current }`                                                                       |
| `yield* engine.settled`                                      | `yield* Sync.settled`, with `Sync` from `@streamsy/sync/testing`, on `Sync.layerMemory` or `Live.layerMemory` |
| `Sync.layerMemory` provides `Engine` and the State services  | Also `Sync.MemoryHost`. `Live.layerMemory` too                                                                |
| `PendingStatus.age`, milliseconds since the start            | `PendingStatus.startedAt`, epoch milliseconds. Age is `now - startedAt`                                       |
| `StreamStatus { id, offset, caughtUp, closed }`              | Adds `online` and `failure: SyncStreamFault \| undefined`                                                     |
| `engine.status`, then `engine.commits`, to follow the status | `engine.statusChanges`                                                                                        |

```ts
// 0.19.0
const handle = yield * engine.entry(listNotes, { notebook });
const rows = yield * Stream.runHead(handle.results);
yield * handle.release;

// in a test
yield * engine.settled;

// Now: the scope holds the entry.
const rows =
  yield *
  Effect.scoped(
    Effect.flatMap(engine.entry(listNotes, { notebook }), (handle) =>
      Stream.runHead(handle.results),
    ),
  );

// Outside Effect, make a scope and close it on unmount.
const scope = Scope.makeUnsafe();
const handle = await runtime.runPromise(
  Scope.provide(engine.entry(listNotes, { notebook }), scope),
);
await runtime.runPromise(Scope.close(scope, Exit.void));

// in a test, with Sync from "@streamsy/sync/testing"
yield * Sync.settled;
```

See [`@streamsy/sync` reference](https://streamsy.dev/docs/reference/sync) and [Errors](https://streamsy.dev/docs/sync/engine#errors).

### `Live.adapter` over an existing engine

This adds an export and breaks nothing. `Live.adapter({ queries })` provides `Live.Status` and the registered `Live.Query` services over a `Sync.Engine` that already exists. `Live.layer` and `Live.layerMemory` are built on it.

| 0.19.0                                                               | Now                                                                                       |
| -------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `Live.layer` builds its own engine. No export takes one              | `Live.adapter({ queries })`: `Layer<Live.Status \| Live.Provided<Q>, never, Sync.Engine>` |
| Headless code reaches the Effect UI engine only through `Live.layer` | Build `Sync.layer` once, and provide `Live.adapter` over it                               |

```ts
// Now: one engine for headless code and Effect UI.
const engine = Sync.layer({ streams }).pipe(
  Layer.provide(RemoteStreams.layer(streams, { baseUrl })),
);

const live = Live.adapter({ queries: [ListNotes] }).pipe(Layer.provideMerge(engine));
```

See [Over an existing engine](https://streamsy.dev/docs/sync/effect-ui#over-an-existing-engine-liveadapter).

### Share declarations between headless code and Effect UI

This adds two forms and breaks nothing. `Live.Query` and `Live.Mutation` wrap values from `Sync.query` and `Sync.mutation`, so an app declares a query or a mutation once and uses it from headless code and from Effect UI. To make that possible, `Sync.query` and `Sync.mutation` now return their interfaces intersected with the precise `args` and `error` types. `Sync.Query` and `Sync.Mutation` do not change, and each returned value is still assignable to them.

| 0.19.0                                                                        | Now                                                                                                                            |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `Live.Query` takes `{ args, view }` or `{ args, views }`                      | Also `{ query, idleTimeToLive? }`, where `query` is a `Sync.query` value                                                       |
| `Live.Mutation` takes `{ args, error, optimistic }` and needs `toLayer(send)` | Also `{ mutation }`, where `mutation` is a `Sync.mutation` value. `toLayer()` uses its `send`, and `toLayer(send)` replaces it |
| `Live.Mutation` requires `args`                                               | A `Sync.mutation` without `args` gives a Command with no arguments                                                             |
| `Sync.query(...)` returns `Sync.Query<A, B>`                                  | `Sync.Query<A, B> & { readonly args: C }`, where `C` is the codecs you passed                                                  |
| `Sync.mutation(...)` returns `Sync.Mutation<A, E, R>`                         | `Sync.Mutation<A, E, R> & { readonly args?: C; readonly error: S }`, where `S` is the refusal schema you passed                |

```ts
// Now: declare once.
const listNotes = Sync.query({
  name: "Notes/list",
  args: Notes.paramCodecs,
  view: View.from(Notes, "note"),
});
const saveNote = Sync.mutation({ name: "Notes/save", args, error: Schema.Never, optimistic, send });

// Headless code.
const rows = engine.watch(listNotes, { notebook: "n1" });

// Effect UI wraps the same values.
class ListNotes extends Live.Query<ListNotes>()("Notes/List", { query: listNotes }) {}

class SaveNote extends Live.Mutation<SaveNote>()("Notes/Save", { mutation: saveNote }) {
  static readonly layer = this.toLayer();
}
```

A test that pins the result of `Sync.mutation(...)` or `Sync.query(...)` with an exact type equality, such as `expectTypeOf(save).toEqualTypeOf<Sync.Mutation<A>>()`, now sees the intersection. Compare with `toExtend` instead. See [Share declarations with headless code](https://streamsy.dev/docs/sync/effect-ui#share-declarations-with-headless-code).
