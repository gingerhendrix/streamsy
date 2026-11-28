# @streamsy/postgres-cdc

Private, Bun-tested Postgres logical replication source for Streamsy. It copies a
publication at one exported snapshot, then appends each committed transaction to
one Streamsy State stream. The application's `Streamsy.state` declaration is the
connector's configuration: its collections, schemas and keys. Single-column primary
keys are required.

## Postgres setup

Postgres 14 is the minimum, because the connector requests binary pgoutput.
Postgres 17 is the tested version. Use `wal_level=logical`, enough `max_replication_slots` and
`max_wal_senders`, and a role allowed to connect, replicate and select every
published table. For an existing database, an administrator can run:

```sql
CREATE ROLE streamsy_cdc LOGIN REPLICATION PASSWORD 'replace-me';
GRANT CONNECT ON DATABASE app TO streamsy_cdc;
GRANT USAGE ON SCHEMA public TO streamsy_cdc;
GRANT SELECT ON public.projects, public.labels TO streamsy_cdc;
CREATE PUBLICATION app_changes FOR TABLE public.projects, public.labels;
ALTER TABLE public.labels REPLICA IDENTITY FULL;
```

Every published table needs exactly one primary-key column. DEFAULT replica
identity provides delete keys; FULL also provides the deleted row as `old_value`.
Replica identities NOTHING and USING INDEX fail `UnsupportedKey`. Use a
publication without row filters or column lists that publishes insert, update,
delete and truncate. The publication must hold exactly the declared tables, or the
connector fails `PublicationMismatch`. Keys must be finite numbers or non-empty
strings; other values stop with `UnsupportedKey` before a row is appended.

For local tests, from the repository root:

```sh
docker compose up -d --wait postgres-logical
STREAMSY_PG_LOGICAL_URL=postgres://streamsy:streamsy@127.0.0.1:54339/streamsy \
  bun run test:postgres-cdc
docker compose rm -sf postgres-logical
```

The root compose service `postgres-logical` is bound to 127.0.0.1:54339 and is
not started by `bun run db:up`. Postgres tests create `projects`, `labels`,
`slice1_publication` and `slice1_slot`, plus isolated `slice2_*` recovery,
`slice3_*` projection, `slice5_*` View, `binary_check*`, `row_types*` and `txid_*` fixtures, and clean up their SQL objects. They refuse other
database URLs. Set `STREAMSY_PG_LOGICAL_RESTART=1` to also run the test that
restarts the `postgres-logical` container; CI does not run it.
`STREAMSY_PG_LOGICAL_SCRATCH` can select a directory for the temporary SQLite
restart database (default: package `.test-data/`).

## Running the connector

```ts
import { Streamsy } from "@streamsy/core";
import { PostgresCdc } from "@streamsy/postgres-cdc";
import { BunStorage } from "@streamsy/storage/bun";
import { Effect, Layer, Redacted, Schema } from "effect";

const Project = Schema.Struct({ id: Schema.Int, name: Schema.String });
const Label = Schema.Struct({ id: Schema.Int, name: Schema.String });

class AppDb extends Streamsy.state<AppDb>()("App/Db", "pg/app", {
  params: {},
  collections: {
    projects: { schema: Project, key: "id" },
    labels: { schema: Label, key: "id" },
  },
}) {}

const connector = PostgresCdc.layer({
  url: Redacted.make("postgres://streamsy_cdc:replace-me@localhost/app"),
  publication: "app_changes",
  slot: "app_changes_slot",
  output: AppDb.at({}),
  tables: { labels: { table: "public.labels" } }, // optional, keyed by collection
  maxTransactionChanges: 100000, // default
  pageSize: 1000, // default, from 1 to 100000
});

const streams = Streamsy.group(AppDb, PostgresCdc.Slots);
const host = connector.pipe(
  Layer.provide(BunStorage.layer(streams, { client: { filename: "./cdc.sqlite" } })),
);

// At the executable edge, keep the layer's scope open for the process lifetime.
await Effect.runPromise(Layer.launch(host));
```

A collection with no `tables` entry maps to the table `public.<collection>`.
`table` takes `"name"` or `"schema.name"`. The declared key must be the primary-key
column unless the entry has a `map`. A collection that uses `Streamsy.frontier` maps
to no table and turns on frontier rows (see below). A bad option is a defect
(`RangeError`).

`PostgresCdc.layer` forks `PostgresCdc.run` and exposes `PostgresCdc.Service` with
`status`, `changes` and `await`. A status has a `state` (starting, snapshotting,
streaming, retrying, failed), the `generation`, the end `lsn` of the last commit the
output holds as 16 hex digits, and the last `failure`. Postgres connection failures,
SQLSTATE classes 08, 40, 53, 55 and 57, and retryable Streamsy faults retry with
jittered exponential backoff from 200 ms to 30 s. Any other failure sets `failed`
and fails `run` and `await` with a `PostgresCdcError`. Scope closure stops
replication and releases SQL connections. A resume uses the slot's confirmed flush
position and the saved slot record; it does not repeat snapshot rows.

## Rows

The connector turns each row into JSON with one field for each column, applies the
table's `map` when present, and decodes the result with the collection's schema as
a reader decodes the wire. Snapshot rows and live rows go through one decoder:
`@effect/sql-pg`'s `PgTypes` decodes binary values for both, using each column's
type OID, so a row has the same JSON before and after its first live change.

| Postgres type                                                               | JSON                                                                                                                                              |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `int2`, `int4`, `float8`, `bool`, `text`, `uuid`, `json`, `jsonb`, `int4[]` | The JSON value                                                                                                                                    |
| `int8`, `numeric`                                                           | Decimal text                                                                                                                                      |
| `timestamp`, `timestamptz`                                                  | ISO text, for example `"2026-11-27T10:00:00.000Z"`                                                                                                |
| `date`                                                                      | `"YYYY-MM-DD"`                                                                                                                                    |
| `time`                                                                      | `"HH:MM:SS"`, with up to 6 fractional digits when they are not zero                                                                               |
| `interval`                                                                  | ISO 8601 duration as Postgres prints it with `IntervalStyle = iso_8601`, for example `"P1DT2H"` or `"P-1Y-2M-3DT-4H"`                             |
| `bytea`                                                                     | Base64                                                                                                                                            |
| `timetz`                                                                    | `"HH:MM:SS+HH:MM"` (tested, outside the design's table)                                                                                           |
| Any other type                                                              | What `PgTypes` gives when it is JSON. `PgTypes` reads a type it has no codec for as UTF-8 text and fails when the bytes are not text (not tested) |

Arrays of `time`, `interval` or `bytea`, an infinite `timestamp`, and any other
value that is not JSON fail `RowDecodeFailed`, as do a `map` that throws and a
row the schema rejects. The error names the table and the column where known. The decoded row's key field must equal the primary key,
or the connector fails `UnsupportedKey`. Changing the key column name or type, or
the DEFAULT replica key set, fails `RelationChanged` before append or ACK.

## Output and guarantees

Snapshot controls bracket keyset-paged upserts copied under REPEATABLE READ READ
ONLY with the slot's exported snapshot. A live change is an `upsert` or a `delete`.
It carries the Postgres `txid` as an unsigned decimal string, the commit time as ISO
`timestamp`, and the source `offset`. Inside a transaction,
`pg_current_xact_id()::xid::text` gives the same `txid`. FULL deletes include
`old_value`; DEFAULT deletes have only a key. An update that changes the primary
key is a delete of the old key, then an upsert, in the same append.

When the declaration has a `Streamsy.frontier` collection, the connector writes a
`Streamsy.Frontier` row `{ stream, offset }`, keyed by `stream`. `stream` is the
`source` option (default: the slot name). `offset` is an LSN as 16 lowercase hex
digits. The row is the last entry of each commit's append, at the commit's end LSN,
also for a commit with no mapped change. In a snapshot it shares the last append
with `snapshot-end`, at the consistent point. It means "this stream reflects the
source up to `offset`". A `reset` stands alone, so after a TRUNCATE the stream has
no frontier row until the new snapshot ends. Frontier rows take the default `txid`.
Confirm a write by its `txid`: an LSN read after `COMMIT` can be past the commit's
own frontier row and then waits for the next decoded commit.

One Postgres transaction is one append across all collections, atomic for
readers. Each append uses the same position for `Stream-Seq` and `headers.offset`:

```text
<generation:6 hex>-<lsn:16 hex>-<phase:1>-<page:8 hex>
```

Phase 0 is snapshot control/page; phase 1 is a WAL commit. Snapshot-start uses page
0 and snapshot-end uses ffffffff. The generation starts at 1 and increases on every
re-snapshot. The slot record, a State stream at `postgres-cdc/slots/<slot>` with one
`slot` collection, stores the slot, generation, consistent point, table set and
snapshotting/streaming phase. Add `PostgresCdc.Slots` to the host's group.

Postgres is acknowledged only after the commit's append succeeds, or after the
server refuses it as an `AppendConflict` with `reason: "sequence"`: an append
accepted before a crash is a duplicate on redelivery. A conflict with another
reason, or with no reason, fails. Readers must apply snapshot brackets;
`DurableState.materialize` does. Keepalives ACK WAL-end only when no transaction is
buffered and every delivered commit is durable. Automatic library ACKs and its
periodic ACK timer are disabled.

## Limits and recovery

- TRUNCATE appends one reset at the transaction's WAL position, persists a recovery
  marker before ACK, then re-snapshots every table in the next generation. Readers
  see empty state right after reset, partial state as snapshot pages arrive, and
  complete state at snapshot-end.
- An UPDATE carrying an unchanged TOAST value under DEFAULT identity fails
  `UnchangedToast` before append or ACK. Use `REPLICA IDENTITY FULL` before those
  updates occur. If the connector already stopped on DEFAULT WAL, stop it, change
  identity, drop its slot, then restart to take a fresh complete snapshot.
- Lost slots, interrupted snapshots, changed publication table sets and orphan
  slots use one recovery path: persist a snapshotting intent in the next generation
  before dropping or creating a slot, export a fresh snapshot, persist its
  consistent point, and bracket the complete copy in that generation on the same
  stream. Snapshot-end removes rows absent from the new copy.
- Transactions buffer in memory until commit. `maxTransactionChanges` counts row
  and truncate messages. Exceeding it fails `TransactionTooLarge` without appending
  or ACKing any part of the transaction. Raise the limit and restart to replay.
- Filters, partition routing, multiple connectors writing the same output, table
  layout and non-Bun hosts are outside the tested contract.

## Read the output with a View

[Task counts](examples/task-counts.ts) declares `AppDb` with `projects`, `tasks`
and a `Streamsy.frontier` collection, passes `AppDb.at({})` as the connector's
`output`, and counts tasks per project with a `View.live` reader from
`@streamsy/views`. A View reads only the collections it names, so the frontier
collection can stay declared. A View does not forward frontier rows. The
[View test](test/postgres/view.test.ts) runs the example against Postgres and
compares the counts with Postgres after the snapshot, inserts, primary-key moves,
a delete and a TRUNCATE. The [Projection test](test/postgres/projection.test.ts)
does the same with a `@streamsy/projection` fold.

## Development

```sh
bun install
bun run --cwd packages/postgres-cdc build
bun run --cwd packages/postgres-cdc test:unit
```

`test:unit` runs vitest over `test/` without `test/postgres`; the root
`bun run test:unit` includes it. `test:postgres` runs only `test/postgres`, which
skips unless `STREAMSY_PG_LOGICAL_URL` is set. The package exports `.` only.
