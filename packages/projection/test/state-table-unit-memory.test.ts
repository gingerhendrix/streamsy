import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Cause, Effect, Exit, Layer, Option, Schema } from "effect";
import { DurableState, MemoryStorage, Streamsy } from "@streamsy/core";
import {
  CheckpointStore,
  Commit,
  Projection,
  StateTable,
  StateTableBackend,
  Transaction,
} from "@streamsy/projection";
import {
  Injected,
  Notes,
  Ops,
  Table,
  applyOps,
  note,
  notes,
  type Op,
} from "./support/state-table-unit.ts";

// StateTable.unit on the memory host: the rows live in the heap of the MemoryStorage owner,
// and the unit joins the owner's transaction instead of a SQL client's.
const host = Layer.mergeAll(
  CheckpointStore.layer,
  Transaction.layer,
  StateTableBackend.layerMemory,
).pipe(Layer.provideMerge(MemoryStorage.layer(Streamsy.group(Ops, Notes))));

const set = (txid: string, id: string, n: number): Op => ({ txid, op: "set", id, n });

const add = (txid: string, id: string, n: number): Op => ({ txid, op: "add", id, n });

const drop = (txid: string, id: string): Op => ({ txid, op: "drop", id, n: 0 });

const append = (workspace: string, ops: Array.NonEmptyReadonlyArray<Op>) =>
  Effect.gen(function* () {
    const stream = yield* Ops;
    yield* stream.create({ workspace });

    return yield* stream.append({ workspace }, ops);
  });

const progress = (workspace: string, offset: string) => {
  const source = Ops.at({ workspace }).id;

  return {
    type: "progress",
    key: source,
    value: { stream: source, offset },
    headers: { operation: "upsert" },
  };
};

const items = (workspace: string) =>
  Effect.gen(function* () {
    return (yield* (yield* Notes).collect({ workspace })).items;
  });

const rowsOf = (
  workspace: string,
  entries: ReadonlyArray<DurableState.Entry<typeof Notes.collections>>,
) => DurableState.changes(Notes.at({ workspace }), {}, entries);

/** The committed rows of the table, after a table run brings it to the stream's tail. */
const tableRows = (workspace: string) =>
  Effect.gen(function* () {
    const table = Table.at({ workspace });
    yield* Projection.run(table);

    return Array.map((yield* table.list("note")).rows, (row) => row.value);
  });

layer(host, { buildPerTest: true })((it) => {
  it.effect("a unit loads, upserts and removes rows, and the frontier ends each append", () =>
    Effect.gen(function* () {
      const workspace = "memory";
      const first = yield* append(workspace, [set("t1", "a", 1), set("t2", "b", 2)]);
      const binding = notes().at({ workspace });

      const stream = yield* Notes;
      const id = Notes.at({ workspace }).id;
      let appends = 0;

      const counted = Projection.run(binding).pipe(
        Effect.provideService(Notes, {
          ...stream,
          wire: {
            ...stream.wire,
            append: (...args: Parameters<typeof stream.wire.append>) => {
              if (args[0] === id) appends += 1;

              return stream.wire.append(...args);
            },
          },
        }),
      );

      // The first unit creates the missing output.
      yield* counted;

      // The second unit reads the first unit's rows from the table.
      const second = yield* (yield* Ops).append({ workspace }, [
        add("t3", "a", 1),
        drop("t4", "b"),
        drop("t5", "missing"),
      ]);

      yield* counted;
      expect(appends).toBe(2);
      expect(yield* items(workspace)).toEqual([
        ...rowsOf(workspace, [
          DurableState.upsert("note", note("a", 1), { headers: { txid: "t1" } }),
          DurableState.upsert("note", note("b", 2), { headers: { txid: "t2" } }),
        ]),
        progress(workspace, first.offset),
        ...rowsOf(workspace, [
          DurableState.upsert("note", note("a", 2), { headers: { txid: "t3" } }),
          DurableState.remove("note", "b", { headers: { txid: "t4" } }),
        ]),
        progress(workspace, second.offset),
      ]);
      expect(yield* tableRows(workspace)).toEqual([note("a", 2)]);
    }),
  );

  it.effect("get returns the unit's own write, and an unchanged row records nothing", () =>
    Effect.gen(function* () {
      const workspace = "own-writes";
      yield* append(workspace, [set("t1", "a", 1)]);
      yield* Projection.run(notes().at({ workspace }));
      const seen: unknown[] = [];

      const binding = notes("unit-notes", (rows) =>
        Effect.gen(function* () {
          yield* rows.load("note", ["a", "b"]);
          seen.push(yield* rows.upsert("note", note("a", 1)));
          seen.push(yield* rows.get("note", "b"));
          seen.push(yield* rows.upsert("note", note("b", 5)));
          seen.push(yield* rows.get("note", "b"));
          seen.push(yield* rows.remove("note", "a"));
          seen.push(yield* rows.get("note", "a"));
          seen.push(rows.changes().length);
        }),
      ).at({ workspace });

      const last = yield* (yield* Ops).append({ workspace }, [set("t2", "z", 0)]);
      yield* Projection.run(binding);
      expect(seen).toEqual([false, undefined, true, note("b", 5), true, undefined, 2]);
      expect((yield* items(workspace)).slice(2)).toEqual([
        ...rowsOf(workspace, [
          DurableState.upsert("note", note("b", 5)),
          DurableState.remove("note", "a"),
        ]),
        progress(workspace, last.offset),
      ]);
    }),
  );

  it.effect("a handler failure leaves the stream, the table and the checkpoint unchanged", () =>
    Effect.gen(function* () {
      const workspace = "rollback";
      yield* append(workspace, [set("t1", "a", 1), set("t1", "b", 1)]);
      yield* Projection.run(notes().at({ workspace }));
      // A second unit syncs the first unit's rows into the table and commits them.
      yield* (yield* Ops).append({ workspace }, [set("t2", "c", 1)]);
      yield* Projection.run(notes().at({ workspace }));
      yield* (yield* Ops).append({ workspace }, [add("t3", "a", 1), drop("t4", "b")]);
      const checkpoints = yield* CheckpointStore;
      const table = Table.at({ workspace });
      let broken = true;

      const binding = notes("unit-notes", (rows, ops) =>
        Effect.gen(function* () {
          yield* applyOps(rows, ops);

          if (broken) return yield* new Injected();

          return undefined;
        }),
      ).at({ workspace });

      // The failed unit's sync moves the table head and rows, and its rollback undoes both.
      const snapshot = Effect.gen(function* () {
        return {
          items: yield* items(workspace),
          offset: yield* table.offset(),
          rows: Array.map((yield* table.list("note")).rows, (row) => row.value),
          checkpoint: yield* checkpoints.load(binding),
        };
      });

      const before = yield* snapshot;
      expect(before.rows).toEqual([note("a", 1), note("b", 1)]);
      const exit = yield* Projection.run(binding).pipe(Effect.exit);
      expect(Exit.isFailure(exit)).toBe(true);

      if (Exit.isFailure(exit))
        expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
          _tag: "Injected",
        });
      expect(yield* snapshot).toEqual(before);

      broken = false;
      yield* Projection.run(binding);
      expect(yield* tableRows(workspace)).toEqual([note("a", 2), note("c", 1)]);
    }),
  );

  it.effect("under Commit.producer the unit fails with unsupported-composition", () =>
    Effect.gen(function* () {
      const workspace = "producer";
      yield* append(workspace, [set("t1", "a", 1)]);

      const binding = Projection.mapAccumBatch({
        id: "unit-producer",
        params: { workspace: Schema.String },
        inputs: { ops: Ops },
        outputs: { notes: Notes },
        commit: Commit.producer,
        frontier: true,
        state: { schema: Schema.Null, initial: null },
        mapAccumBatch: (state, _batch, unit) =>
          Effect.gen(function* () {
            const rows = yield* StateTable.unit(Table.at(unit.params));

            return [state, { notes: rows.changes() }] as const;
          }),
      }).at({ workspace });

      const exit = yield* Projection.run(binding).pipe(Effect.exit);
      expect(Exit.isFailure(exit)).toBe(true);

      if (Exit.isFailure(exit))
        expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
          _tag: "ProjectionFault",
          reason: { _tag: "UnsupportedComposition" },
        });
      expect(yield* (yield* Notes).head({ workspace }).pipe(Effect.flip)).toMatchObject({
        _tag: "StreamNotFound",
      });
    }),
  );
});
