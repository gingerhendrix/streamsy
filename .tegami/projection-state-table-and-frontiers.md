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

## Publish frontier rows with one `frontier` option

A projection publishes how far it has read each input with its `frontier` option. Each unit writes one `Streamsy.Frontier` row for each input that it moved, holding the offset the unit accepted. The value says where the rows go:

- **`frontier: true`** on `Projection.emit`, `Projection.mapAccum`, `Projection.mapAccumBatch` and `View.circuit` appends the rows to each fixed State output that declares a `Streamsy.frontier` collection, after the unit's rows in the same append. Units that emit no rows of their own still publish.
- **`frontier: X`** on every projection kind and on `StateTable.define` writes the rows to the frontier stream `X`, or `Projection.perGeneration` of it, as part of the unit. A server can wait on it with `Streamsy.awaitFrontier`.
- **Both:** on the emit kinds, a frontier stream can also be an ordinary output under `frontier: true`, as in `outputs: { rows: Doubled, progress: DoubledFrontier }, frontier: true`.

Both forms write the same rows. An input that closes gets one row with `closed: true`, even when its offset did not move. A removed or expired input gets no row. A State input that declares a frontier collection has its frontier rows forwarded, before the rows of the direct inputs, keeping the greatest offset for each source in a unit. `StateTable.define(State, { frontier })` forwards the frontier rows of `State`. Both forms need `Commit.transaction` or `Commit.producer`. The compiler rejects `frontier: true` on `fold` and `process`, and a `RangeError` covers JavaScript callers.

See [Publish a frontier](https://streamsy.dev/docs/projections/frontier) and [Frontier rows](https://streamsy.dev/docs/projections/outputs#frontier-rows). `/docs/projections/accepted` redirects to the new page.

## Replace `accepted` with `frontier`

**Breaking change:** The `accepted` option is removed from every projection kind, `Projection.wake` and `StateTable.define`. Write `frontier: X` in its place. Passing `accepted` throws `RangeError("Projection <id>: accepted was removed. Use frontier: in its place.")`, and error messages say `frontier requires ...` in place of `accepted requires ...`.

```ts
// Before
Projection.fold({ inputs, accepted: TotalsAccepted, commit: Commit.transaction, ... });
StateTable.define(Synced, { accepted: SyncedAccepted });

// After
Projection.fold({ inputs, frontier: TotalsFrontier, commit: Commit.transaction, ... });
StateTable.define(Synced, { frontier: SyncedFrontier });
```

- **Forwarded rows:** A frontier stream now also gets the frontier rows of a State input that declares a frontier collection. Before, an accepted stream held only the rows of the direct inputs.
- **Producer retries:** The private output name of the frontier stream stays `@streamsy/accepted`, so a unit that retries across the upgrade does not append its row twice.

## Rename `Projection.wake` to `Projection.frontier`

**Breaking change:** `Projection.wake` is now `Projection.frontier`, and `Projection.WakeOutput` is now `Projection.FrontierStream`, the type of a frontier stream class. `triggers` takes `FrontierStream<{}>` classes.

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

`Projection.frontier` is shorthand for the `frontier` option on a projection with no handler, with two differences. It still deletes the row of a removed or expired source, so triggers clear their outputs, and it does not forward the frontier rows of a State source. It no longer takes an `accepted` option, so it cannot publish its row to a second stream. Its checkpoints, producer positions and stored rows are unchanged. See [Write rows](https://streamsy.dev/docs/streams/frontier#write-rows).
