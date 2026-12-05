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
| `Sync.Mutation<A, E, R>`, where `E` is the error type of `send`                                                   | `E` is the type of the `error` schema. `send` may fail with anything. `mutate` fails with `E \| Sync.Failure`                  |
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

// The error is the refusal type (never here) or Sync.Failure.
const run: Effect.Effect<void, Sync.Failure> = engine.mutate(save, args);
```

See [`@streamsy/sync` reference](https://streamsy.dev/docs/reference/sync).
