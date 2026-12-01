---
packages:
  "group:streamsy": minor
---

## Run `Commit.transaction`, the registry and triggers on the storage owner

**Breaking change:** `Transaction` and `Transaction.layer` are removed from `@streamsy/projection`, with no alias. `Commit.transaction` and `Commit.transactionWithCleanup` require `StorageOwner`, and they read and write their checkpoints through that owner, not through a `CheckpointStore` from context. The record keys do not change, so existing checkpoints resume. A checkpoint store on another owner than the transaction can no longer be written. `CheckpointStore.layer` now requires `StorageOwner`, and you add it only for `Commit.checkpoint`, `Commit.producer` and `Commit.atLeastOnce`. `CheckpointStore.layerMemory` is unchanged.

**Breaking change:** The projection registry keeps its state on the storage owner. `Projection.attach` and `ProjectionWakeup.attach` always register their runner, and `Projection.Registry.layer` requires `StorageOwner`. You can place `Projection.Registry.layer` anywhere in the layer graph, and build it more than once. A registry covers one owner, so a process with two owners has two registries, and the check for one runner for each projection id runs on every host.

**Breaking change:** `triggers: [X]` adds each trigger class `X` to the requirements of `Projection.attach` and `ProjectionWakeup.attach`. A trigger stream with no service in context is a compile error, where it used to run as a local trigger that never fired. Local or remote is still decided when the layer is built, by the owner of the trigger's service.

**Breaking change:** A declared output of a `Commit.transaction` projection that is on another owner is a defect, not a `ProjectionFault` with `UnsupportedComposition`. `Projection.attach` checks every declared output when its layer is built and dies with a message that names the projection, the output and both owners, so the app does not start. A direct `Projection.run` dies in the call. `UnsupportedComposition` stays for capability limits: a commit that cannot retire, a store that cannot list, a remote output that lacks a protocol feature, and a handler that writes to a stream on another owner inside a transactional unit.

`CheckpointStoreApi` has an optional `owner`, the `OwnerId` of the storage owner whose records hold the checkpoints. `CheckpointStore.layer` sets it, and `Commit.producer` creates a missing output only on that owner. A store that wraps another by spread, for example to wrap `load`, keeps it.

`Commit` has an optional `list(id)` member that returns the bindings with a live checkpoint. The built-in commits implement it, and `Projection.attach` uses the declared commit's `list` for startup replay. A durable attachment no longer fails on a host without marks, because every owner has them. A transaction or rescan failure of a checkpoint or trigger now carries the owner's `StorageFault` with the operation `transaction`.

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
import { Projection } from "@streamsy/projection";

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

See [Run projections](https://streamsy.dev/docs/projections/run), [`Commit`](https://streamsy.dev/docs/reference/projection/commit) and [`CheckpointStore`](https://streamsy.dev/docs/reference/projection/checkpoint-store).
