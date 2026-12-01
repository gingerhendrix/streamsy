---
packages:
  "group:streamsy": minor
---

## Reach the storage owner through `StorageOwner`

**Breaking change:** A local host now provides one `StorageOwner` service in place of the `Storage` and `CommitBoundary` services. `StorageOwner` has the owner's `id`, its `capabilities`, its `withTransaction` and its `committed` subscription. `Storage`, `CommitBoundary` and `CommitBoundaryApi` are removed from `@streamsy/core`, with no alias. `StorageShape` stays as the type that a storage adapter implements, but it is no longer the service of a `Context` tag.

**Breaking change:** `StorageOwner.withTransaction` fails with `StorageFault` in place of `SqlError`. A SQL host maps each SQL error once, from the body, `BEGIN`, `COMMIT` or a commit hook, to a `StorageFault` with the operation `transaction`, `isRetryable` from the SQL error, and the `SqlError` as its cause.

**Breaking change:** The host layers return `StorageOwner` and no longer return `Reactivity`. `SqlStorage.layer` and `SqlStorage.layerProtocol` take the client constructor as a `client` option, as `BunStorage.layer` already does, and `SqlStorage.clientLayer` is removed. The host gives the client its `Reactivity` and closes the client with the layer. To put two owners on one client, pass `client: Effect.succeed(existing)`.

| Layer                                                   | Before                                                                                  | After                                       |
| ------------------------------------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------- |
| `MemoryStorage.layer(group)`                            | `Storage \| CommitBoundary \| Host<G>` and internal services                            | `StorageOwner \| Host<G>`                   |
| `BunStorage.layer(group, options)`                      | `Storage \| CommitBoundary \| SqlClient \| Reactivity \| Host<G>` and internal services | `StorageOwner \| SqlClient \| Host<G>`      |
| `DurableObjectStorage.layer(group, options)`            | The same as `BunStorage.layer`                                                          | `StorageOwner \| SqlClient \| Host<G>`      |
| `SqlStorage.layer(group)` over `SqlStorage.clientLayer` | The same as `BunStorage.layer`                                                          | `SqlStorage.layer(group, { client })`       |
| `Protocol.layer(options)` requires                      | `Storage`                                                                               | `StorageOwner`                              |
| Cloudflare object `layer` option                        | `Layer<Storage \| R, StorageFault, L>`                                                  | `Layer<StorageOwner \| R, StorageFault, L>` |
| `StorageContract({ layer })`, `faultyStorage(layer)`    | `Layer<Storage \| ...>`                                                                 | `Layer<StorageOwner>`                       |

| Before                                                                                             | After                                                         |
| -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| `yield* CommitBoundary` then `boundary.withTransaction(body)`                                      | `yield* StorageOwner` then `owner.withTransaction(body)`      |
| `withTransaction(body)` fails with `E \| SqlError`                                                 | `withTransaction(body)` fails with `E \| StorageFault`        |
| `(yield* Storage).committed`                                                                       | `(yield* StorageOwner).committed`                             |
| `stream.owner: object`                                                                             | `stream.owner: OwnerId`, compared with `owner.id`             |
| `SqlStorage.layer(group).pipe(Layer.provideMerge(SqlStorage.clientLayer(PgClient.make({ url }))))` | `SqlStorage.layer(group, { client: PgClient.make({ url }) })` |

```ts
import { Effect, Layer } from "effect";
import { StorageOwner } from "@streamsy/core";
import { SqlStorage } from "@streamsy/storage";
import { PgClient } from "@effect/sql-pg";

// Before
const host = SqlStorage.layer(streams).pipe(
  Layer.provideMerge(SqlStorage.clientLayer(PgClient.make({ url }))),
);
const commit = Effect.flatMap(CommitBoundary, (boundary) => boundary.withTransaction(body));

// After
const host = SqlStorage.layer(streams, { client: PgClient.make({ url }) });
const commit = Effect.flatMap(StorageOwner, (owner) => owner.withTransaction(body));
```

`Streamsy.bind` no longer throws `RangeError` when the exposed storage does not own the protocol wires, because no second service can disagree with them. A stream service carries its owner's `id` in `owner`. A stream bound over remote wires gets its own id.

A storage adapter builds its owner with `buildStorageOwner` from `@streamsy/core/internal`, and Streamsy packages read its parts with `ownerParts`. The internal `OwnerRecords`, `CommitHooks` and `ProjectionMarks` services, and `attachOwner` and `ownerOf`, are removed. Stored data does not change: owner record keys, mark rows and trigger cursors keep their format.

See [Storage contract](https://streamsy.dev/docs/reference/core/storage), [Write a storage adapter](https://streamsy.dev/docs/storage/adapter) and [`SqlStorage`](https://streamsy.dev/docs/reference/storage/sql-storage).
