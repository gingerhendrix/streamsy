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

- **Postgres and MySQL:** `StateTable.migrate` now creates its tables on SQLite, Postgres, and MySQL (the SQLite DDL is unchanged). Key columns compare in byte order on every dialect so `list` pages match SQLite, and units lock the head row on Postgres and MySQL so concurrent syncs of one stream apply in turn. Postgres rejects NUL (`\u0000`) in collection names and keys; MySQL limits collection names to 64 code points and keys to 192 code points. Upserts past a dialect limit fail before writing with a non-retryable `ProjectionFault` (`invalid-record`), and `FoldByKey` checks rows before appending (`invalid-output`). See [Postgres](https://streamsy.dev/docs/storage/postgres#state-table-key-limits) and [MySQL](https://streamsy.dev/docs/storage/mysql#state-table-key-limits).
- **Memory hosts:** Provide `StateTableBackend.layerMemory` over `MemoryStorage` (requires `CommitBoundary`, no `migrate` needed). Writes stay private to the owner's transaction until commit, rollback drops them, and `list` matches SQLite byte order. Reads and writes inside a unit must run on the unit's fiber. See [Memory storage](https://streamsy.dev/docs/storage/memory#projections-state-tables-and-views).

See [`StateTableBackend`](https://streamsy.dev/docs/reference/projection/state-table#statetablebackend).

## Build frontier read models with `StateTable.unit`

Call `StateTable.unit(table)` inside a `Projection.mapAccumBatch` handler under `Commit.transaction` (with or without `frontier: true`). It creates a missing unwrapped output, syncs the table, and returns `UnitRows`: `load` and `get` read the unit's own writes before stored rows, `upsert` and `remove` record one change per call with headers while skipping unchanged rows, and returning `changes()` lets the kernel append them with frontier rows in one append. See [Publish frontier rows from a fold](https://streamsy.dev/docs/projections/fold-by-key#publish-frontier-rows-from-a-fold) and [`StateTable.unit`](https://streamsy.dev/docs/reference/projection/state-table#statetableunit).

## Unified `frontier` option and `Projection.frontier`

Projections now publish how far they have read each input through one unified `frontier` option, replacing `accepted` and renaming `Projection.wake`.

Each unit writes one `Streamsy.Frontier` row for every input it advanced (with `closed: true` when an input closes, even if its offset did not move; removed or expired inputs emit no row) and forwards frontier rows from any State input that declares a `Streamsy.frontier` collection (keeping the greatest offset per source). Both modes require `Commit.transaction` or `Commit.producer`:

- **`frontier: true`** on `Projection.emit`, `Projection.mapAccum`, `Projection.mapAccumBatch`, and `View.circuit` appends frontier rows to every fixed State output declaring a `Streamsy.frontier` collection (including units with no data rows). Passing `frontier: true` to `fold` or `process` is rejected at compile time and throws `RangeError` at runtime.
- **`frontier: FrontierStream`** on any projection kind and `StateTable.define` writes frontier rows to that frontier stream (or `Projection.perGeneration` of it) as part of the unit, ready to await with `Streamsy.awaitFrontier`. Emit kinds can also include a frontier stream in `outputs` under `frontier: true`.

### Breaking changes

1. **`accepted` removed:** Replace `accepted: X` with `frontier: X` on every projection declaration and `StateTable.define`. Passing `accepted` throws `RangeError`, and validation errors now say `frontier requires ...`. Frontier streams also now receive forwarded frontier rows from State inputs (previously `accepted` held only direct input offsets). The private output name remains `@streamsy/accepted` so in-flight producer retries stay idempotent across upgrades.

```ts
// Before
Projection.fold({ inputs, accepted: TotalsAccepted, commit: Commit.transaction, ... });
StateTable.define(Synced, { accepted: SyncedAccepted });

// After
Projection.fold({ inputs, frontier: TotalsFrontier, commit: Commit.transaction, ... });
StateTable.define(Synced, { frontier: SyncedFrontier });
```

2. **`Projection.wake` renamed to `Projection.frontier`:** `Projection.WakeOutput` is now `Projection.FrontierStream`, and `triggers` accepts `FrontierStream<{}>` classes. `Projection.frontier` keeps its existing checkpoints, producer positions, and stored rows, still deletes rows for removed/expired sources, does not forward State input frontiers, and no longer accepts an `accepted` option.

```ts
// Before
const filesWake = Projection.wake({ id: "files-wake", params, input: Files, output: UserWake });

// After
const filesFrontier = Projection.frontier({
  id: "files-wake",
  params,
  input: Files,
  output: UserFrontier,
});
```

See [Publish a frontier](https://streamsy.dev/docs/projections/frontier), [Frontier rows](https://streamsy.dev/docs/projections/outputs#frontier-rows), and [Write rows](https://streamsy.dev/docs/streams/frontier#write-rows). `/docs/projections/accepted` redirects to `/docs/projections/frontier`.
