import { Streamsy } from "@streamsy/core";
import { View } from "@streamsy/views";
import { Effect, type Redacted, Schema, Stream } from "effect";
// An application imports this from "@streamsy/postgres-cdc".
import { PostgresCdc } from "../src/index.ts";

const Project = Schema.Struct({ id: Schema.Int, name: Schema.String });

const Task = Schema.Struct({ id: Schema.Int, project_id: Schema.Int, title: Schema.String });

/**
 * The connector's configuration and the View's input. Each collection maps to the
 * table `public.<collection>`: `projects (id int primary key, name text NOT NULL)` and
 * `tasks (id int primary key, project_id int NOT NULL, title text NOT NULL)`.
 */
export class AppDb extends Streamsy.state<AppDb>()("Example/AppDb", "pg/app", {
  params: {},
  collections: {
    projects: { schema: Project, key: "id" },
    tasks: { schema: Task, key: "id" },
    // Optional. Turns on frontier rows. A View reads only the collections it names.
    frontier: Streamsy.frontier,
  },
}) {}

/** Provide `AppDb` and `PostgresCdc.Slots` from one storage layer. */
export const streams = Streamsy.group(AppDb, PostgresCdc.Slots);

export const connector = (url: Redacted.Redacted) =>
  PostgresCdc.layer({
    url,
    publication: "app_changes",
    slot: "app_changes_slot",
    output: AppDb.at({}),
  });

const projects = View.from(AppDb, "projects");

/** The number of tasks in each project, with the project's name. */
export const taskCounts = View.from(AppDb, "tasks")
  .join(projects, { as: "project", on: (task, project) => task.project_id.eq(project.id) })
  .groupBy((row) => ({ projectId: row.project_id, name: row.project.name }))
  .aggregate(() => ({ tasks: View.count() }));

export const reader = View.live({ id: "task-counts", params: {}, views: { taskCounts } });

/** Log the counts after the initial replay, then after each committed change. */
export const watchCounts = Effect.gen(function* () {
  const live = yield* reader.at({});
  yield* live.caughtUp;

  yield* live.snapshots.pipe(
    Stream.map(({ rows }) => rows.taskCounts),
    Stream.changesWith(Object.is),
    Stream.runForEach((counts) => Effect.log(counts)),
  );
}).pipe(Effect.scoped);
