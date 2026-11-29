# @streamsy/postgres-cdc

Postgres logical replication into a Streamsy State stream. The connector copies a
publication at one exported snapshot, then appends each committed transaction as
one append of `upsert` and `delete` changes. The application's `Streamsy.state`
declaration is the connector's configuration: its collections, schemas and keys.

Postgres 14 is the minimum, because the connector requests binary pgoutput.
Postgres 17 is the tested version. The connector is tested on Bun.

## Install

```sh
bun add @streamsy/postgres-cdc @streamsy/core @effect/sql-pg effect
```

## Run the connector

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
    frontier: Streamsy.frontier, // optional. Declaring it turns frontier rows on
  },
}) {}

const connector = PostgresCdc.layer({
  url: Redacted.make("postgres://streamsy_cdc:replace-me@localhost/app"),
  publication: "app_changes",
  slot: "app_changes_slot",
  output: AppDb.at({}),
  tables: { labels: { table: "audit.labels" } }, // optional, keyed by collection
});

const streams = Streamsy.group(AppDb, PostgresCdc.Slots);
const host = connector.pipe(
  Layer.provide(BunStorage.layer(streams, { client: { filename: "./cdc.sqlite" } })),
);

await Effect.runPromise(Layer.launch(host));
```

Read the output with a `View`, a `StateTable` or `DurableState.materialize`, using
the same `AppDb` declaration or one that declares a subset of its collections. See
[examples/task-counts.ts](examples/task-counts.ts).

## Documentation

- [Overview](https://streamsy.dev/docs/postgres-cdc)
- [Set up Postgres](https://streamsy.dev/docs/postgres-cdc/setup)
- [The output stream](https://streamsy.dev/docs/postgres-cdc/output)
- [Recovery and failures](https://streamsy.dev/docs/postgres-cdc/recovery)
- [Reference](https://streamsy.dev/docs/reference/postgres-cdc)

## Development

`bun run --cwd packages/postgres-cdc test:unit` runs the unit tests. The Postgres
tests need the root compose service `postgres-logical` on 127.0.0.1:54339:

```sh
docker compose up -d --wait postgres-logical
STREAMSY_PG_LOGICAL_URL=postgres://streamsy:streamsy@127.0.0.1:54339/streamsy \
  bun run test:postgres-cdc
docker compose rm -sf postgres-logical
```

Set `STREAMSY_PG_LOGICAL_RESTART=1` to also run the test that restarts the
container. CI does not run it.
