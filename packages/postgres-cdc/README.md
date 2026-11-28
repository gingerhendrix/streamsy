# @streamsy/postgres-cdc

Private Bun-first Postgres logical replication source for Streamsy 0.9. It copies a
publication at one exported snapshot, then appends committed transactions to
Durable State streams. Publication layout is the default; table layout writes
one stream per table. Single-column primary keys are required.

## Postgres setup

Use Postgres 17 with `wal_level=logical`, enough `max_replication_slots` and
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

Every configured table needs exactly one primary-key column. DEFAULT replica
identity provides delete keys; FULL also provides the deleted row as `old_value`.
Replica identities NOTHING and USING INDEX are rejected in this slice. Use a
publication without row filters or column lists. The table list must exactly
match the publication. A table `map` must preserve its primary-key column and its
key representation. Keys must map to finite numbers or non-empty strings;
unsupported values stop with typed `UnsupportedKey` before a row is appended.

For local tests:

```sh
docker compose -f packages/postgres-cdc/compose.yaml up -d --wait
PGCDC_URL=postgres://streamsy:streamsy@127.0.0.1:54339/streamsy \
  bun run --cwd packages/postgres-cdc test:integration
docker compose -f packages/postgres-cdc/compose.yaml down
```

The isolated compose project is `streamsy-extras-postgres-cdc`, bound to
127.0.0.1:54339. Integration tests create `projects`, `labels`, `slice1_publication`
and `slice1_slot`, plus isolated `slice2_*` recovery and `slice3_*` table/projection
fixtures. They restart only this compose project's Postgres and clean up their SQL
objects. They refuse other database URLs. `PGCDC_SCRATCH` can select a directory
for the temporary SQLite restart database (default: package `.test-data/`).

## Running the connector

Install `effect@4.1.5` alongside the package. Provide a Streamsy reader and writer;
they can be in-process storage or `RemoteStreams.layerProtocol` over HTTP. Keep
the same persistent Streamsy storage when restarting the connector.

```ts
import { PostgresCdc } from "@streamsy/postgres-cdc";
import { BunStorage } from "@streamsy/storage/bun";
import { Effect, Layer } from "effect";

const storage = BunStorage.layerProtocol({
  client: { filename: "./cdc.sqlite" },
});
const connector = PostgresCdc.layer({
  url: "postgres://streamsy_cdc:replace-me@localhost/app",
  publication: "app_changes",
  slot: "app_changes_slot",
  tables: [{ name: "projects" }, { name: "labels" }],
  prefix: "pg", // default
  maxTransactionChanges: 100000, // default, positive integer
  pageSize: 1000, // default, between 1 and 100000
  layout: "publication", // default; or "table" for one stream per table
}).pipe(Layer.provide(storage));

// At the executable edge, keep the layer's scope open for the process lifetime.
await Effect.runPromise(Layer.launch(connector));
```

The layer exposes `PostgresCdc.status`, a `SubscriptionRef` with phases starting,
snapshotting, streaming, retrying and failed. Use `SubscriptionRef.changes` to
observe it. Scope closure stops replication and releases SQL connections. A
fatal failure stays visible in status. Connection failures and retryable Streamsy
faults retry with jittered exponential backoff, capped at 30 seconds. A resume
uses the slot's confirmed flush position and the saved streaming status; it does
not repeat snapshot rows.

The output stream is `<prefix>.<publication>`, here `pg.app_changes`. Each table
is a collection named `table` in public, or `schema.table` elsewhere. Declare a
matching `StreamAddress.state` with each collection's schema and primary-key field
to read it through `Streams` and fold it with `DurableState.materialize`.

With `layout: "table"`, ids are `<prefix>.<schema>.<table>`, for example
`pg.public.projects` and `pg.public.labels`. Each stream contains only its table
collection, with the same collection name as publication layout. Each table
stream gets its own snapshot-start, pages and snapshot-end. Snapshot positions
share a consistent point and generation; page numbers increase across the copy.
The status stream remains `pg.app_changes.__cdc` in either layout.

Each table config accepts `schema` (default public), `name`, an optional
`map(row)` returning a JSON dictionary, and an optional `valueSchema` validating
the mapped dictionary. Default mapping preserves JSON, converts Date to ISO,
bigint to decimal text and Buffer to base64. An unsupported column fails typed
`DecodePoison`, naming the table and column. Custom maps must preserve keys;
non-key column additions and removals pass through the default dictionary schema.
Changing the key column name or type, or the DEFAULT replica key set, fails typed
`RelationChanged` before append or ACK. Added and dropped non-key columns pass
through; custom schemas may reject them. FULL pgoutput marks all columns as keys,
so the connector validates the configured primary-key column's presence and type.

## Output and guarantees

Snapshot controls bracket keyset-paged upserts copied under REPEATABLE READ READ
ONLY with the slot's exported snapshot. Live INSERT, UPDATE and DELETE changes
carry the original operation on the wire, Postgres `txid`, commit ISO timestamp
and source `offset`. Streamsy 0.7 State readers normalize insert/update to upsert;
read JSON directly when inspecting original operation headers. FULL deletes
include `old_value`; DEFAULT deletes have only a key.
Primary-key value changes emit a delete of the old key followed by an update
upsert of the new row in the same append. FULL supplies `old_value` on that delete.

In publication layout, one Postgres transaction is one append across all
collections, atomic for readers. In table layout, a transaction touching N tables
is N appends with the same sequence, one per touched stream. Commit order is
preserved within each stream, but cross-table transactions are not atomic for
readers. A crash between appends leaves streams temporarily at different
positions; redelivery skips streams already at that sequence and appends to the
others. Each append uses the same position for `Stream-Seq` and `headers.offset`:

```text
<generation:6 hex>-<lsn:16 hex>-<phase:1>-<page:8 hex>
```

Phase 0 is snapshot control/page; phase 1 is a WAL commit. Snapshot-start uses page
0 and snapshot-end uses ffffffff. The generation starts at 1 and increases on every re-snapshot. A separate Durable
State stream `<prefix>.<publication>.__cdc`, collection `slot`, stores the slot,
generation, consistent point, table set, layout and snapshotting/streaming phase.
Only the connector reads this bookkeeping stream.

Postgres is acknowledged only after every append for the commit succeeds or
returns an `AppendConflict` whose message is exactly `Sequence conflict`. An append accepted
before a crash is rejected as a duplicate on redelivery, then acknowledged.
Other append conflicts fail. The published HTTP client/server test pins that
exact message, since Streamsy 0.7 has no separate conflict reason tag.

Only published tables are visible. Readers must apply snapshot brackets;
`DurableState.materialize` already does. The source retains WAL until durable
output permits ACK. Keepalive requests ACK WAL-end when no transaction is buffered and every
preceding delivered commit is durable. While a transaction or library backlog
exists they ACK only the last durable position, never past pending output.
Automatic library ACKs and its periodic ACK timer are disabled.

## Limits and recovery

- Composite or missing primary keys fail `UnsupportedKey`.
- In publication layout, TRUNCATE appends one reset at the transaction's WAL
  position, persists a recovery marker before ACK, then re-snapshots every table in the next generation.
  The copy includes any other changes in the truncate transaction. Readers see
  empty state right after reset, partial state as snapshot pages arrive, and
  complete state at snapshot-end. Publications that truncate often should use table
  layout.
  In table layout, TRUNCATE resets only each truncated table's stream at the
  transaction position and continues streaming without a re-snapshot. Rows written
  after the truncate in the same transaction follow reset in that same append;
  other tables keep their rows. Multiple resets of one table in a transaction
  collapse to one reset plus its surviving changes.
- An UPDATE carrying an unchanged TOAST marker under DEFAULT identity fails
  typed `UnchangedToast`, naming table and column, before append or ACK. Fix with
  `ALTER TABLE public.projects REPLICA IDENTITY FULL` before those updates occur.
  If the connector already stopped on DEFAULT WAL, changing identity cannot
  repair the buffered transaction: stop the connector, change identity, drop its
  slot, then restart to take a fresh complete snapshot. Under FULL,
  pgoutput supplies the old row; the parser fills unchanged values from it.
  A missing FULL fallback also fails `UnchangedToast`. Other unsupported decoded
  values stop with `DecodePoison`.
- Lost slots, interrupted snapshots, changed configured publication table sets and
  orphan slots without status use one recovery path: persist a snapshotting intent
  in the next generation before dropping or creating a slot, export a fresh
  snapshot, persist its consistent point, and bracket the complete copy in that
  generation on the same stream (every active table stream in table layout).
  Intent has an empty consistent point because no snapshot exists yet; its status sequence sorts before the exported status.
  A restart from either snapshotting status repeats recovery in a strictly higher
  generation, including repeated stops during slot replacement. Snapshot-end
  removes rows absent from the new copy. Update the configured table list to match
  any publication change before restarting. A newly added table gets a new stream
  and bracket in table layout; a removed table's old stream stops updating.
  Switching layouts also forces this recovery path, so newly selected streams
  receive a full snapshot. Status saved before layout was recorded means
  publication layout.
  The connector owns its slot; an active slot cannot be dropped and is retried.
- Transactions buffer in memory until commit. `maxTransactionChanges` defaults
  to 100000 source row/truncate messages; relation and control messages do not
  count. Exceeding it fails typed `TransactionTooLarge` with txid and limit,
  without appending or ACKing any part of the transaction. Increase the limit
  and restart to replay. It bounds change count, not bytes or individual row size.
- Filters, partition routing, multiple connectors writing the same output and
  non-Bun hosts are outside the tested contract.

## Consumer projection example

[Project counts](examples/project-counts.ts) uses published `@streamsy/projection`
0.7 to fold CDC rows into `byStatus`, a project count per status. Its input table
has `id int primary key, status text NOT NULL`. It retains rows so a DEFAULT delete
with only a key can subtract the old status; key changes work as delete + upsert.
Stock `DurableState.materialize` applies reset and snapshot brackets. The example
recomputes counts from retained rows for clarity; it is intended for small datasets.
Use a single-table publication for publication layout, or its table stream.

After the connector has populated `pg.public.projects` in the same SQLite file:

```ts
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";
import { Effect, Layer } from "effect";
import { projectCounts } from "./examples/project-counts.ts";

const example = projectCounts("pg.public.projects");
const storage = BunStorage.layerProtocol({ client: { filename: "./cdc.sqlite" } });
const host = Layer.merge(CheckpointStore.layer, Protocol.bind(storage, example.streams)).pipe(
  Layer.provide(storage),
);
const result = await Effect.runPromise(
  Projection.run(example.projection.at({})).pipe(Effect.provide(host)),
);
console.log(result.state.byStatus);
```

`Projection.run` catches up and saves rows, counts and offsets together. Keep one
host graph alive and use `Projection.follow` to consume continuously. The
[integration test](test/integration/projection.test.ts) runs the connector and
projection on shared storage in both layouts and compares the aggregate with
Postgres after inserts, updates, deletes, a primary-key move and truncate.

## Development

```sh
bun install
bun run --cwd packages/postgres-cdc build
bun run --cwd packages/postgres-cdc test:unit
bun run check
```

`test:unit` runs `bun test test`; integration tests skip unless `PGCDC_URL` is set.
`test:integration` runs only `test/integration`. The test feed on the `/testing`
subpath is queue-backed, with deterministic ACK observation; `/replication` owns
the replaceable replication service. Export maps point at owning modules, built
by tsdown into dist.

The Bun spike proved pg replication with pg-logical-replication 2.6.0, an exported
snapshot name from CREATE_REPLICATION_SLOT, snapshot import while that connection
idles, and manual commit ACK. No pgwire fallback was needed.
