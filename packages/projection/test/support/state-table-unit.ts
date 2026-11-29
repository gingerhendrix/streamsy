import { Array, Effect, Schema } from "effect";
import type { SqlError } from "effect/sql";
import { Streamsy } from "@streamsy/core";
import {
  Commit,
  Projection,
  type ProjectionFault,
  StateTable,
  type StateTableBackend,
} from "@streamsy/projection";

// The fields are out of alphabetical order, one is optional and one is an array, so that a
// stored row and an encoded row compare equal only if both keep the schema's key order.
export const Note = Schema.Struct({
  title: Schema.String,
  id: Schema.String,
  count: Schema.Finite,
  tags: Schema.Array(Schema.String),
  editedBy: Schema.optionalKey(Schema.String),
});

export type Note = typeof Note.Type;

export const Op = Schema.Struct({
  txid: Schema.String,
  op: Schema.Literals(["set", "add", "drop"]),
  id: Schema.String,
  n: Schema.Finite,
});

export type Op = typeof Op.Type;

export class Ops extends Streamsy.json<Ops>()("Unit/Ops", "unit-ops/:workspace", {
  params: { workspace: Schema.String },
  schema: Op,
}) {}

export class Notes extends Streamsy.state<Notes>()("Unit/Notes", "unit-notes/:workspace", {
  params: { workspace: Schema.String },
  collections: {
    note: { schema: Note, key: "id" },
    progress: Streamsy.frontier,
  },
}) {}

export const Table = StateTable.define(Notes);

export type Rows = StateTable.UnitRows<typeof Notes.collections>;

/** A note as an event writes it: keys in another order than the schema's. */
export const note = (id: string, count: number): Note => {
  const row = { count, tags: ["x", "y"], id, title: `note ${id}` };

  // An edited note carries the optional field.
  return count > 1 ? { ...row, editedBy: "editor" } : row;
};

/** `set` writes a count, `add` adds to the current count, `drop` removes the note. */
export const applyOps = (rows: Rows, ops: ReadonlyArray<Op>) =>
  Effect.gen(function* () {
    yield* rows.load(
      "note",
      Array.map(ops, (op) => op.id),
    );

    for (const op of ops) {
      const headers = { headers: { txid: op.txid } };

      if (op.op === "drop") {
        yield* rows.remove("note", op.id, headers);
        continue;
      }

      const base = op.op === "add" ? ((yield* rows.get("note", op.id))?.count ?? 0) : 0;
      yield* rows.upsert("note", note(op.id, base + op.n), headers);
    }
  });

/** A tagged failure for tests that make a handler fail. */
export class Injected extends Schema.TaggedError<Injected, { readonly brand: unique symbol }>()(
  "Injected",
  {},
) {}

/** A unit's handler. `R` is what it needs beside the backend, such as a SQL host's `SqlClient`. */
export type Handle<R = never> = (
  rows: Rows,
  ops: ReadonlyArray<Op>,
) => Effect.Effect<void, ProjectionFault | Injected | SqlError.SqlError, StateTableBackend | R>;

/** A frontier read model on `StateTable.unit`, as the docs show it. */
export const notes = <R = never>(id = "unit-notes", handle: Handle<R> = applyOps) =>
  Projection.mapAccumBatch({
    id,
    params: { workspace: Schema.String },
    inputs: { ops: Ops },
    outputs: { notes: Notes },
    commit: Commit.transaction,
    frontier: true,
    state: { schema: Schema.Null, initial: null },
    mapAccumBatch: (state, batch, unit) =>
      Effect.gen(function* () {
        const rows = yield* StateTable.unit(Table.at(unit.params));
        yield* handle(rows, batch.ops.items);

        return [state, { notes: rows.changes() }] as const;
      }),
  });
