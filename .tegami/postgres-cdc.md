---
packages:
  "group:streamsy": minor
---

## Stream Postgres changes into State with `@streamsy/postgres-cdc`

The new package `@streamsy/postgres-cdc` copies a Postgres publication into a Durable State stream, then appends each committed transaction to the same stream. Your `Streamsy.state` declaration is its configuration: each collection maps to a published table, and its schema and key decode the table's rows. Pass `output: AppDb.at({})` to `PostgresCdc.layer`, and add `PostgresCdc.Slots` to the host's group for the connector's checkpoint.

```ts
const connector = PostgresCdc.layer({
  url: Redacted.make("postgres://..."),
  publication: "app_changes",
  slot: "app_changes_slot",
  output: AppDb.at({}),
});

const host = connector.pipe(
  Layer.provide(BunStorage.layer(Streamsy.group(AppDb, PostgresCdc.Slots), { client })),
);
```

- Each transaction is one append of `upsert` and `delete` changes, with the Postgres `txid` and the commit time. Snapshots are bracketed by `snapshot-start` and `snapshot-end`, and a `TRUNCATE` writes `reset` and a new snapshot.
- Snapshot rows and live rows have the same JSON. `time`, `interval` and `bytea` have defined forms. Arrays of `time`, `interval` or `bytea`, and an infinite `timestamp`, fail with `RowDecodeFailed`.
- A reader may declare a subset of the connector's collections. Adding a table to the publication needs no reader deploy first, unless the reader sets `strict: true`.
- `PostgresCdc.layer` provides `PostgresCdc.Service` with `status`, `changes` and `await`. `PostgresCdc.run` runs the connector in the current fiber and fails with a typed `PostgresCdcError` when it stops.

The first release has these limits:

- One State stream for the whole publication.
- Confirm a write by its `txid`. An LSN read after `COMMIT` confirms only when the next decoded commit arrives.
- Frontier rows reach a derived stream only through a projection or a `View.circuit` with `frontier: true`. `View.live` has no frontier rows.
- Postgres 14 or later, tested on Postgres 17 and on Bun. The `failover: true` option, which PlanetScale Postgres requires, needs Postgres 17.

See [Postgres CDC](https://streamsy.dev/docs/postgres-cdc).

## Tell a redelivered append from a conflict with `AppendConflict.reason`

`AppendConflict` has an optional `reason`: `"sequence"` when the `Stream-Seq` does not sort after the last one, and `"content-type"` when the content type differs. A writer that retries with the same `Stream-Seq` can treat `"sequence"` as a duplicate. A Streamsy server sends the reason in the new `stream-conflict-reason` response header of the 409, and the remote client reads it back. A response without the header gives no `reason`. The header is a change to the HTTP wire contract, and the frozen wire fixture records it on both conflict responses. If your server sets CORS headers, expose `stream-conflict-reason`. See [`AppendConflict`](https://streamsy.dev/docs/reference/core/errors#appendconflict).

## Record a stream's source position with `Streamsy.Frontier`

`Streamsy.Frontier` is a row `{ stream, offset }` that says a State stream reflects a source up to `offset`. Add `Streamsy.frontier` to a declaration's collections under any name. `@streamsy/postgres-cdc` writes this row after each commit and snapshot when the declaration has one. A projection or a `View.circuit` with `frontier: true` also writes it to its State output, for its inputs and for the frontier rows they forward. See [Frontier rows](https://streamsy.dev/docs/streams/durable-state#frontier-rows) and [`Streamsy.Frontier`](https://streamsy.dev/docs/reference/core/streamsy#streamsyfrontier-and-streamsyfrontier).
