---
packages:
  "group:streamsy": minor
---

## `@streamsy/sync` redesign: one breaking release

**Breaking change:** `@streamsy/sync` breaks its 0.18.0 API once, in this release. Every breaking change to sync is listed in this note, so a migration from 0.18.0 is one pass. The fixes that change no type are in the separate `@streamsy/sync` fixes note.

### Public types and exports

**Breaking change:** the second type parameter of `Sync.Mutation` is now the refusal type, and `Sync.Settled`, `Sync.Token`, `Sync.token` and `Live.Result` are removed. Each removed name is a compile error with one fix.

| 0.18.0                                                                                                            | Now                                                                                                                            |
| ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `Sync.Mutation<A, E, R>`, where `E` is the error type of `send`                                                   | `E` is the type of the `error` schema. `send` may fail with anything. `mutate` fails with `E \| Sync.MutateError`              |
| `Sync.mutation<C, E, R>(...)` with `E` as the `send` error                                                        | `E` is the `error` schema. Inference from the definition does not change, so only code that names `E` changes                  |
| `Sync.Mutation.error: Schema.Top`                                                                                 | `Schema.Schema<E>`. A `Sync.Mutation` built by hand needs an `error` schema of its refusal type                                |
| `Sync.Settled`                                                                                                    | `void`                                                                                                                         |
| `Sync.Token`, `Sync.token`                                                                                        | `Frontier.Token`, `Frontier.token` from `@streamsy/core`                                                                       |
| `Live.Result<Row>`                                                                                                | `Sync.Result<ReadonlyArray<Row>>`                                                                                              |
| `Result.offsets: Readonly<Record<string, string>>`                                                                | `Readonly<Record<string, InputOffset>>`, the type of `Commit.offsets`. A fake `Result` in a test needs `Offset.make` or `"-1"` |
| `Sync.Txid` was a schema only                                                                                     | `Sync.Txid` is also the type of a `Txid` confirmation                                                                          |
| `Answer`, `ArgCodecs`, `Args`, `Collections`, `ReaderView`, `Rows`, `TxParams`, `Views`, `ViewSpec` were internal | Exported as types on `Sync`, so an adapter for another UI framework can name every type in a `Sync` signature                  |

```ts
// 0.18.0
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
- `MutationOutcomeUnknown { mutation, txid, attempts, cause }`: `send` failed with an error that is not a refusal, and the retries ran out. `cause` is the last error. The server may have applied the write.

`InvalidStreamParams` from `@streamsy/core` and `ViewDataFault` from `@streamsy/views` pass through. `MutationUnconfirmed`, for a confirmation that does not arrive in time or whose stream closes, joins `mutate`'s errors in this same release, so an exhaustive `catchTags` on `mutate` breaks once.

**Breaking change:** the engine's error types name the classes:

- `engine.entry` fails with `Sync.EntryError`, `SyncClosed | InvalidStreamParams`. It used to succeed after the engine closed, with a handle whose `key` was `""`, and to die on an argument that cannot form a stream id, such as `"a/b"`.
- `EntryHandle.results` fails with `Sync.ResultError`, `SyncClosed | SyncStreamFault | ViewDataFault`. `engine.watch` fails with both unions.
- `engine.mutate` fails with `E | Sync.MutateError`, where `Sync.MutateError` is `SyncClosed | InvalidStreamParams | SyncStreamFault | MutationOutcomeUnknown`.
- `Live.Query` and `Live.Mutation` use the class unions as their Effect UI error schemas, and compare each error by reference.

**Breaking change:** a State missing from `Sync.layer`, and a confirmation token that a written replica can never confirm, are defects. Only a code change fixes them.

**Breaking change:** a mutation whose `optimistic` throws on its first run is not sent. A `tx.at` params value that cannot form a stream id fails `mutate` with `InvalidStreamParams`, and any other throw is a defect. A replay that throws still writes nothing, and the engine now logs it once for the mutation with `Effect.logError` in place of setting `lastFailure` on every replay.

**Breaking change:** when the engine closes, the open `results` streams of held entries fail with `SyncClosed`. They used to end without an error, which Effect UI treats as a defect for a query with no first result. An entry that its last holder released still ends without an error. A waiting `mutate` fails with `SyncClosed`, and later calls fail with it.

**Breaking change:** `Status.lastFailure` is a `Sync.FailureRecord { seq, at, error, query }`. `seq` is the `seq` of the commit that recorded it, so a larger `seq` is a newer failure, and `at` is in epoch milliseconds. `error` is a `SyncStreamFault`, a `MutationOutcomeUnknown` or a `ViewDataFault`, and `query` names the query of a `ViewDataFault`. A query's `ViewDataFault` is now recorded. A defect and a refusal are not. `Live.Status` decodes the record. The `Instrumentation.onOptimisticFailure` event has `cause`, the thrown value, in place of `failure`, and fires once for each mutation.

Each 0.18.0 `Sync.Failure` maps to a class or a defect by its `reason` text:

| 0.18.0 `reason`                                                            | Now                                                                                                                                                                               |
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

| 0.18.0                                                                 | Now                                                                                             |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `Sync.Failure`, `Schema.is(Sync.Failure)`, `failure.reason`            | `SyncClosed`, `SyncStreamFault`, `MutationOutcomeUnknown`, matched by tag. Show `error.message` |
| `Schema.is(StreamNotFound)(failure.cause)`                             | `Schema.is(SyncStreamFault)(error) && Schema.is(StreamNotFound)(error.reason)`                  |
| `status.lastFailure: Sync.Failure \| undefined`, compared by reference | `status.lastFailure: Sync.FailureRecord \| undefined`, compared by `seq`                        |
| `entry` after close: a handle with `key: ""`                           | `entry` fails with `SyncClosed`                                                                 |
| Open `results` at engine close: the stream ends                        | The stream fails with `SyncClosed`                                                              |
| A throwing first `optimistic` run: no rows, `send` still runs          | No rows, nothing sent, `mutate` fails                                                           |

```ts
// 0.18.0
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
    SyncStreamFault: (fault) => Effect.succeed(fault.isRetryable ? "Try again." : "Reload."),
  }),
);
```

See [`@streamsy/sync` reference](https://streamsy.dev/docs/reference/sync) and [Errors](https://streamsy.dev/docs/sync/engine#errors).
