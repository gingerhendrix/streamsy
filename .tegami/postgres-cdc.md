---
packages:
  "@streamsy/postgres-cdc": minor
---

## Stream Postgres changes into State with `@streamsy/postgres-cdc`

`@streamsy/postgres-cdc` is now published. Install it with `bun add @streamsy/postgres-cdc @streamsy/core @effect/sql-pg effect`.

The connector copies a Postgres publication at one exported snapshot into a Durable State stream, then appends each committed transaction to the same stream. Your `Streamsy.state` declaration is its configuration: each collection maps to a published table, and its schema and key decode the table's rows. Pass `output: AppDb.at({})` to `PostgresCdc.layer` and add `PostgresCdc.Slots` to the host's group for the connector's checkpoint.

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

- **Transactions and snapshots:** Each committed transaction is one append of `upsert` and `delete` changes with the Postgres `txid` and commit time. Initial copies are bracketed by `snapshot-start` and `snapshot-end`, and a `TRUNCATE` writes `reset` followed by a new snapshot.
- **Unified decoding:** Snapshot and live rows produce the same JSON, with defined forms for `time`, `interval`, and `bytea`. Arrays of `int8`, `timestamp`, `timestamptz`, `time`, `interval`, or `bytea`, infinite `timestamp`/`timestamptz` values, and non-finite `float4`/`float8` values fail with `RowDecodeFailed`.
- **Frontier rows and subset readers:** Declaring a `Streamsy.frontier` collection turns on frontier rows after each commit and snapshot. Readers may declare a subset of the connector's collections, so adding a table to the publication does not require deploying readers first unless they set `strict: true`.
- **Service and failover slots:** `PostgresCdc.layer` provides `PostgresCdc.Service` (`status`, `changes`, `await`). `PostgresCdc.run` runs in the current fiber and fails with a typed `PostgresCdcError` when it stops. Set `failover: true` on Postgres 17 to create a failover slot (required by PlanetScale Postgres).

Limits in this first release:

- One State stream for the whole publication.
- Confirm a write by its `txid`. An LSN read after `COMMIT` confirms immediately on a quiet database, or waits for the next decoded commit when other WAL was written in between.
- Frontier rows reach a derived stream only through a projection or `View.circuit` with a `frontier` option (`frontier: true` or a frontier stream class); `View.live` has no frontier rows.
- Requires Postgres 15 or later (`failover: true` requires Postgres 17 or later); tested on Postgres 17 and Bun.

See [Postgres CDC](https://streamsy.dev/docs/postgres-cdc) and [Postgres CDC reference](https://streamsy.dev/docs/reference/postgres-cdc).
