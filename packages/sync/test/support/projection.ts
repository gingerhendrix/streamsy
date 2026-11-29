import { DurableState } from "@streamsy/core";
import { Commit, Projection } from "@streamsy/projection";
import { Array, Predicate, Record, Schema } from "effect";
import { Events, Workspaces } from "./schema.ts";

// Events -> Workspaces. The projection is the authority on rows: it applies
// each event's changes to its own copy of the rows, and writes a frontier row
// `{ stream, offset }` last in every unit, as frontier.ts in the projected
// sync spike does.

/** WIP limit, as in the API vision: at most 3 in_progress issues per project. */
export const WIP_LIMIT = 3;

type Row = Readonly<Record<string, Schema.Json>>;

type Entry = DurableState.Entry<typeof Workspaces.collections>;

const ck = (type: string, key: string) => `${type}\u0000${key}`;

const same = (a: Row | undefined, b: Row | undefined) =>
  a !== undefined && b !== undefined && JSON.stringify(a) === JSON.stringify(b);

export interface ProjectionStats {
  units: number;
  events: number;
  rowsWritten: number;
  /** Changes that wrote no row because the row did not change. */
  unchanged: number;
  /** Changes the projection refused: an update or delete of a missing row, or a WIP breach. */
  ignored: number;
  /** Time inside the handler, summed over units. The kernel's checkpoint and append are outside it. */
  handlerMs: number;
  /** Wall-clock marks of the last unit's handler, for the read-model bench. */
  lastHandler: { start: number; end: number };
}

export const projectionStats: ProjectionStats = {
  units: 0,
  events: 0,
  rowsWritten: 0,
  unchanged: 0,
  ignored: 0,
  handlerMs: 0,
  lastHandler: { start: 0, end: 0 },
};

const inProgress = (rows: Record<string, Row>, projectId: Schema.Json | undefined) =>
  Array.filter(
    Record.toEntries(rows),
    ([id, r]) =>
      id.startsWith("issue\u0000") && r.projectId === projectId && r.status === "in_progress",
  ).length;

export const workspaceProjection = Projection.mapAccumBatch({
  id: "workspace-rows",
  params: Workspaces.paramCodecs,
  inputs: { events: Events },
  outputs: { rows: Workspaces },
  commit: Commit.transaction,
  frontier: true,
  state: {
    schema: Schema.Record(Schema.String, Schema.Record(Schema.String, Schema.Json)),
    initial: {},
  },
  mapAccumBatch: (state, batch) => {
    const t0 = performance.now();
    const next = { ...state };
    const out: Entry[] = [];

    for (const event of batch.events.items) {
      projectionStats.events++;
      const headers = { headers: { txid: event.txid } };

      for (const change of event.changes) {
        const key = change.op === "upsert" ? change.value.id : change.key;

        if (!Predicate.isString(key)) throw new Error("Expected a string row key");
        const id = ck(change.type, key);
        const base = next[id];

        if (change.op === "delete") {
          if (base === undefined) {
            projectionStats.ignored++;
            continue;
          }

          delete next[id];
          // SAFETY: the fixture server emits changes for the declared State collections.
          // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- A dynamic fixture dispatches against the State declarations.
          out.push(DurableState.remove(change.type, key, headers) as Entry);
          continue;
        }

        if (change.op === "update" && base === undefined) {
          projectionStats.ignored++;
          continue;
        }

        const row: Row = change.op === "upsert" ? change.value : { ...base, ...change.patch };

        // A move into in_progress past the WIP limit is refused here, after the API accepted the event.
        if (
          change.type === "issue" &&
          row.status === "in_progress" &&
          base?.status !== "in_progress" &&
          inProgress(next, row.projectId) >= WIP_LIMIT
        ) {
          projectionStats.ignored++;
          continue;
        }

        if (same(base, row)) {
          projectionStats.unchanged++;
          continue;
        }

        next[id] = row;
        // SAFETY: the fixtures pair each collection with a row of that collection.
        // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The projection's append encodes against the declared State schema.
        out.push(DurableState.upsert(change.type, row, headers) as Entry);
      }
    }

    projectionStats.units++;
    const t1 = performance.now();
    projectionStats.handlerMs += t1 - t0;
    projectionStats.lastHandler = { start: t0, end: t1 };
    projectionStats.rowsWritten += out.length;

    return [next, { rows: out }] as const;
  },
});
