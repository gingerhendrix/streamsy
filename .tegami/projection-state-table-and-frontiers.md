---
packages:
  "@streamsy/projection": minor
---

## Run `StateTable` and `FoldByKey` on Postgres, MySQL, and in memory

`StateTable` and `FoldByKey` now run on Postgres, MySQL, and `MemoryStorage` hosts alongside SQLite and Cloudflare Durable Objects.

**Breaking change:** `StateTable` and `FoldByKey` now require `StateTableBackend` in place of `SqlClient.SqlClient`. Existing SQL hosts must provide `StateTableBackend.layerSql` alongside `Transaction.layer` over the storage owner's `SqlClient`.

```ts
import { Layer } from "effect";
import { CheckpointStore, StateTableBackend, Transaction } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";

const host = Layer.mergeAll(
  CheckpointStore.layer,
  Transaction.layer,
  StateTableBackend.layerSql,
).pipe(Layer.provideMerge(BunStorage.layer(group, { client })));
```

- **Postgres and MySQL:** `StateTable.migrate` now creates its tables on SQLite, Postgres, and MySQL (the SQLite DDL is unchanged). Key columns compare in byte order on every dialect so `list` pages match SQLite, and units lock the head row on Postgres and MySQL so concurrent syncs of one stream apply in turn. Postgres rejects NUL (`\u0000`) in collection names and keys; MySQL limits collection names to 64 code points and keys to 192 code points. Upserts past a dialect limit fail before writing with a non-retryable `ProjectionFault` (`invalid-record`), and `FoldByKey` checks rows before appending (`invalid-output`). See [Postgres and MySQL](https://streamsy.dev/docs/projections/state-table#postgres-and-mysql).
- **Memory hosts:** Provide `StateTableBackend.layerMemory` over `MemoryStorage` (requires `CommitBoundary`, no `migrate` needed). Writes stay private to the owner's transaction until commit, rollback drops them, and `list` matches SQLite byte order. Reads and writes inside a unit must run on the unit's fiber. See [Memory hosts](https://streamsy.dev/docs/projections/state-table#memory-hosts).

See [`StateTableBackend`](https://streamsy.dev/docs/reference/projection/state-table#statetablebackend).

## Build frontier read models with `StateTable.unit`

Call `StateTable.unit(table)` inside a `Projection.mapAccumBatch` handler under `Commit.transaction` (with or without `frontier: true`). It creates a missing unwrapped output, syncs the table, and returns `UnitRows`: `load` and `get` read the unit's own writes before stored rows, `upsert` and `remove` record one change per call with headers while skipping unchanged rows, and returning `changes()` lets the kernel append them with frontier rows in one append. See [Publish frontier rows from a fold](https://streamsy.dev/docs/projections/fold-by-key#publish-frontier-rows-from-a-fold) and [`StateTable.unit`](https://streamsy.dev/docs/reference/projection/state-table#statetableunit).

## Publish and forward frontier rows from projections

Add `Streamsy.frontier` to a State output's collections and set `frontier: true` on `Projection.emit`, `Projection.mapAccum`, or `Projection.mapAccumBatch`. The projection appends direct and forwarded source offsets after the unit's rows in the same append, including units that emit no rows of their own. See [Frontier rows](https://streamsy.dev/docs/projections/outputs#frontier-rows).
