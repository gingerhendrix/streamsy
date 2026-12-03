---
subject: Storage owner
packages:
  "group:streamsy": minor
---

## Reach the storage owner through `StorageOwner`

**Breaking change:** Local hosts now provide one `StorageOwner` service in place of `Storage` and `CommitBoundary`. `StorageOwner` exposes `id`, `capabilities`, `withTransaction` and `committed`. `Storage`, `CommitBoundary` and `CommitBoundaryApi` are removed from `@streamsy/core` with no alias, while `StorageShape` stays as the interface that storage adapters implement.

**Breaking change:** `StorageOwner.withTransaction` fails with `StorageFault` instead of `SqlError`. A SQL host maps every SQL error from the body, `BEGIN`, `COMMIT` or a commit hook once to a `StorageFault` with operation `transaction`, `isRetryable` from the SQL error and the `SqlError` as its cause.

**Breaking change:** Host layers now provide `StorageOwner` and no longer provide `Reactivity`. `SqlStorage.layer` and `SqlStorage.layerProtocol` take the client constructor as a `client` option (matching `BunStorage.layer`), and `SqlStorage.clientLayer` is removed. The host gives the client its `Reactivity` and closes the client with the layer. To put two owners on one client, pass `client: Effect.succeed(existing)`.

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

`Protocol.bind` no longer throws `RangeError` for a mismatched storage owner because only one owner service exists. Each stream service carries its owner's `OwnerId` in `owner`, and a stream bound over remote wires gets its own id.

Storage adapters build an owner with `buildStorageOwner` from `@streamsy/core/internal`, and Streamsy packages read its parts with `ownerParts`. The internal `OwnerRecords`, `CommitHooks` and `ProjectionMarks` services, along with `attachOwner` and `ownerOf`, are removed. Stored data formats (owner record keys, mark rows and trigger cursors) do not change.

See [Storage contract](https://streamsy.dev/docs/reference/core/storage), [Write a storage adapter](https://streamsy.dev/docs/storage/adapter) and [`SqlStorage`](https://streamsy.dev/docs/reference/storage/sql-storage).

## Run `Commit.transaction`, the registry and triggers on `StorageOwner`

**Breaking change:** `Transaction` and `Transaction.layer` are removed from `@streamsy/projection` with no alias. `Commit.transaction` and `Commit.transactionWithCleanup` now require `StorageOwner` and read and write their checkpoints through that owner instead of a `CheckpointStore` from context. Record keys do not change, so existing checkpoints resume.

`CheckpointStore.layer` now requires `StorageOwner`, and you only need it for `Commit.checkpoint`, `Commit.producer` and `Commit.atLeastOnce`. `CheckpointStore.layerMemory` is unchanged.

**Breaking change:** The projection registry keeps its state on the storage owner. `Projection.attach` and `ProjectionWakeup.attach` always register their runner, and `Projection.Registry.layer` requires `StorageOwner`. You can place `Projection.Registry.layer` anywhere in the layer graph and build it more than once. Each owner has its own registry, and the check for one runner per projection id runs on every host.

**Breaking change:** Passing `triggers: [X]` adds each trigger class `X` to the requirements of `Projection.attach` and `ProjectionWakeup.attach`. A missing trigger service is now a compile error instead of a local trigger that never fires. Whether a trigger runs locally or remotely is still decided from the trigger service's owner when the layer builds.

**Breaking change:** A declared output of a `Commit.transaction` projection on another owner is now a defect rather than a `ProjectionFault` with `UnsupportedComposition`. `Projection.attach` checks every declared output when its layer builds and dies with a message naming the projection, output and both owners. Direct `Projection.run` dies in the call.

`UnsupportedComposition` remains for capability limits: a commit that cannot retire, a store that cannot list, a remote output missing a protocol feature or a handler writing to a stream on another owner inside a transactional unit.

`CheckpointStoreApi` gains an optional `owner` (`OwnerId`). `CheckpointStore.layer` sets it, and `Commit.producer` creates a missing output only on that owner. Wrapping a store by spread preserves it.

`Commit` gains an optional `list(id)` member returning bindings with a live checkpoint, which the built-in commits implement and `Projection.attach` uses for startup replay. Durable attachments no longer fail on hosts without marks because every owner has them, and transaction or rescan failures of checkpoints or triggers carry the owner's `StorageFault` with operation `transaction`.

| Before                                                                                                         | After                                                                                                  |
| -------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `Layer.mergeAll(CheckpointStore.layer, Transaction.layer).pipe(Layer.provideMerge(storage))`                   | `storage` alone for `Commit.transaction`, or `CheckpointStore.layer.pipe(Layer.provideMerge(storage))` |
| `Commit.transaction` requires `CheckpointStore \| Transaction`                                                 | `Commit.transaction` requires `StorageOwner`                                                           |
| `CheckpointStore.layer` requires `CommitBoundary \| OwnerRecords`                                              | `CheckpointStore.layer` requires `StorageOwner`                                                        |
| `Projection.Registry.layer` must sit below the attach layers with `Layer.provideMerge`                         | `Projection.Registry.layer` in any position, for example in `Layer.mergeAll`                           |
| `Projection.Registry.layer: Layer<Registry>`                                                                   | `Projection.Registry.layer: Layer<Registry, never, StorageOwner>`                                      |
| `Projection.attach(p, { triggers: [X] })` requires `Storage` and the handler's services                        | It requires `StorageOwner`, the handler's services and `X`                                             |
| `ProjectionFault` with `UnsupportedComposition` for a transactional output on another owner, at the first unit | A defect when the attach layer is built, or in `Projection.run`                                        |

```ts
import { Layer } from "effect";
import { CheckpointStore, Projection } from "@streamsy/projection";

// Before
const host = Layer.mergeAll(
  Projection.attach(commandChanges, { durable: true }),
  Projection.attach(perform, { durable: true, triggers: [CommandChanges] }),
).pipe(
  Layer.provideMerge(Projection.Registry.layer),
  Layer.provideMerge(Layer.mergeAll(CheckpointStore.layer, Transaction.layer)),
  Layer.provideMerge(local),
);

// After
const host = Layer.mergeAll(
  Projection.attach(commandChanges, { durable: true }),
  Projection.attach(perform, { durable: true, triggers: [CommandChanges] }),
  Projection.Registry.layer,
).pipe(Layer.provideMerge(CheckpointStore.layer), Layer.provideMerge(local));
```

See [Run projections](https://streamsy.dev/docs/projections/run), [Attach projections](https://streamsy.dev/docs/projections/attach), [Projection registry](https://streamsy.dev/docs/projections/registry), [`Commit`](https://streamsy.dev/docs/reference/projection/commit) and [`CheckpointStore`](https://streamsy.dev/docs/reference/projection/checkpoint-store).

## Run State tables and views on `StorageOwner`

**Breaking change:** `StateTableBackend` and `ViewBackend` are removed with no alias. `StateTable`, `FoldByKey` and `View` circuits now require `StorageOwner` and take their store from the host: SQL tables on the owner's client for a SQL host, or an in-memory store for `MemoryStorage`. You no longer wire `layerSql` or `layerMemory` to match the host.

**Breaking change:** `StateTable.migrate` and `View.migrate` are now `Effect` values instead of functions of a SQL client. Each requires `StorageOwner`, creates its tables on a SQL owner's client and does nothing on a memory owner. Run one with `yield* StateTable.migrate` or as a layer with `Layer.effectDiscard(View.migrate)`.

A State table or view can no longer target a different SQL client than the owner's. Memory view state is now scoped to each owner, so two circuits on one `MemoryStorage` host share one store separated by namespace.

| Before                                                                    | After                                         |
| ------------------------------------------------------------------------- | --------------------------------------------- |
| `StateTableBackend.layerSql`, `StateTableBackend.layerMemory`             | Nothing. The storage owner provides the store |
| `ViewBackend.layerSql`, `ViewBackend.layerMemory`                         | Nothing. The storage owner provides the store |
| `StateTable` and `FoldByKey` require `StateTableBackend`                  | They require `StorageOwner`                   |
| A `View` circuit requires `CheckpointStore \| Transaction \| ViewBackend` | It requires `StorageOwner`                    |
| `yield* StateTable.migrate(sql)`                                          | `yield* StateTable.migrate`                   |
| `Layer.effectDiscard(View.migrate(sql))`                                  | `Layer.effectDiscard(View.migrate)`           |

```ts
import { Layer } from "effect";
import { BunStorage } from "@streamsy/storage/bun";
import { View } from "@streamsy/views";

// Before
const host = Layer.mergeAll(CheckpointStore.layer, Transaction.layer, ViewBackend.layerSql).pipe(
  Layer.provideMerge(BunStorage.layer(streams, { client: { filename } })),
);

// After
const host = Layer.effectDiscard(View.migrate).pipe(
  Layer.provideMerge(BunStorage.layer(streams, { client: { filename } })),
);
```

See [State tables](https://streamsy.dev/docs/projections/state-table), [`StateTable`](https://streamsy.dev/docs/reference/projection/state-table) and [Declare and run views](https://streamsy.dev/docs/views/declare-and-run).
