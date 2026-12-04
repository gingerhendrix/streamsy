/**
 * The output declaration and the connector options. `app_projects` and `app_tasks` are
 * published as `app_changes`, and replicate into one State stream, `pg/app`.
 */
import { DurableState, Streamsy, Frontier } from "@streamsy/core";
import { PostgresCdc } from "@streamsy/postgres-cdc";
import { Array, Effect, Record, Redacted, Schema } from "effect";

const Project = Schema.Struct({ id: Schema.Int, name: Schema.String });

const Task = Schema.Struct({ id: Schema.Int, project_id: Schema.Int, title: Schema.String });

/** Maps to `public.app_projects` and `public.app_tasks`. */
export class AppDb extends Streamsy.state<AppDb>()("Example/AppDb", "pg/app", {
  collections: {
    projects: { schema: Project, key: "id" },
    tasks: { schema: Task, key: "id" },
    frontier: Frontier.collection,
  },
}) {}

/** The output and the slot record, stored together in the object's SQLite database. */
export const streams = Streamsy.group(AppDb, PostgresCdc.Slots);

export const publication = "app_changes";

/** The connector options. `failover: true` needs Postgres 17 or later. PlanetScale requires it. */
export const connectorOptions = (url: string, slot: string) =>
  ({
    url: Redacted.make(url),
    publication,
    slot,
    output: AppDb.address(),
    failover: true,
    tables: {
      projects: { table: "public.app_projects" },
      tasks: { table: "public.app_tasks" },
    },
  }) satisfies PostgresCdc.Options<AppDb, typeof AppDb.collections>;

/**
 * The current rows of each table, materialized from the output stream. It reads the whole
 * stream, so its cost grows with the stream. Before the first snapshot the stream does not
 * exist, and every table is empty.
 */
export const rows = Effect.gen(function* () {
  const items = yield* (yield* AppDb).singleton.collect().pipe(
    Effect.map((read) => read.items),
    Effect.catchTag("StreamNotFound", () => Effect.succeed([])),
  );

  const state = DurableState.materialize(DurableState.materialized(AppDb), items);

  return Record.fromEntries(
    Array.map(Record.toEntries(state.rows), ([name, table]) => [name, [...table.values()]]),
  );
});
