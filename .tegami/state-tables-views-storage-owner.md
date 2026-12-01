---
packages:
  "group:streamsy": minor
---

## Run State tables and views on the storage owner

**Breaking change:** `StateTableBackend` and `ViewBackend` are removed, with no alias. `StateTable`, `FoldByKey` and `View` circuits require `StorageOwner` and take their store from the host: SQL tables on the owner's client on a SQL host, and an in-memory store on a `MemoryStorage` host. You no longer pick `layerSql` or `layerMemory` to match the host.

**Breaking change:** `StateTable.migrate` and `View.migrate` are Effect values, not functions of a SQL client. Each requires `StorageOwner`, creates its tables on a SQL owner's client, and does nothing on a memory owner. Run one with `yield* StateTable.migrate` or as a layer with `Layer.effectDiscard(View.migrate)`.

A State table or a view on a SQL client other than the owner's can no longer be written. Memory view state is now kept for each owner, so two circuits on one `MemoryStorage` host share one store and stay apart by their namespaces.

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
