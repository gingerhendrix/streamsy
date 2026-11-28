import { DurableState, Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { Record, Schema } from "effect";

const Project = Schema.Struct({ id: Schema.Int, status: Schema.String });

const Counts = Schema.Struct({
  rows: Schema.Record(Schema.String, Project),
  snapshot: Schema.NullOr(Schema.Array(Schema.String)),
  byStatus: Schema.Record(Schema.String, Schema.Int),
});

// Projects is the connector's output declaration: pass Projects.at({}) as its output.
// The collection maps to the table public.<collection>. Use a publication of only that table.
export const projectCounts = (streamId: string, collection = "projects") => {
  class Projects extends Streamsy.state<Projects>()(`Example/Projects/${streamId}`, streamId, {
    params: {},
    collections: { [collection]: { schema: Project, key: "id" } },
  }) {}

  const projection = Projection.fold({
    id: `project-counts:${streamId}:${collection}`,
    params: {},
    inputs: { source: Projects },
    state: { schema: Counts, initial: { rows: {}, snapshot: null, byStatus: {} } },
    fold: (state, { item }) => {
      // Keep rows as well as counts: DEFAULT deletes carry just a key, and key moves
      // arrive as delete + upsert. Stock materialization also handles recovery brackets.
      const next = DurableState.materialize(
        {
          rows: { [collection]: new Map(Record.toEntries(state.rows)) },
          snapshot: state.snapshot === null ? undefined : new Set(state.snapshot),
        },
        [item],
      );

      const rows = Record.fromEntries(next.rows[collection] ?? []);
      const counts = new Map<string, number>();

      for (const row of Record.values(rows))
        counts.set(row.status, (counts.get(row.status) ?? 0) + 1);

      return {
        rows,
        snapshot: next.snapshot === undefined ? null : [...next.snapshot],
        byStatus: Record.fromEntries(counts),
      };
    },
  });

  return { Projects, projection, streams: Streamsy.group(Projects) };
};
