import { layer } from "@effect/vitest";
import { asOwned } from "@streamsy/core/testing";
import { expect } from "vitest";
import { Array, Cause, Effect, Exit, Layer, Option, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { DurableState, Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, StateTable, type ProjectionKey } from "@streamsy/projection";
import { layerSqlite } from "./support/sqlite.ts";
import {
  Injected,
  Note,
  Notes,
  Ops,
  Table,
  applyOps,
  note,
  notes,
  type Op,
} from "./support/state-table-unit.ts";

class Generated extends Streamsy.state<Generated>()(
  "Unit/Generated",
  "unit-gen/:workspace/g/:rev",
  {
    params: { workspace: Schema.String, rev: Schema.FiniteFromString },
    collections: { note: { schema: Note, key: "id" } },
  },
) {}

const GeneratedTable = StateTable.define(Generated);

const host = () => {
  const local = layerSqlite();

  const streams = asOwned(
    Protocol.bind(local, Streamsy.group(Ops, Notes, Generated)).pipe(Layer.provideMerge(local)),
  );

  return Layer.effectDiscard(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* StateTable.migrate;
      yield* sql`CREATE TABLE IF NOT EXISTS unit_test_index (id TEXT PRIMARY KEY) WITHOUT ROWID`;
    }),
  ).pipe(Layer.provideMerge(streams));
};

const set = (txid: string, id: string, n: number): Op => ({ txid, op: "set", id, n });

const add = (txid: string, id: string, n: number): Op => ({ txid, op: "add", id, n });

const drop = (txid: string, id: string): Op => ({ txid, op: "drop", id, n: 0 });

const append = (workspace: string, ops: Array.NonEmptyReadonlyArray<Op>) =>
  Effect.gen(function* () {
    const stream = yield* Ops;
    yield* stream.at({ workspace }).create();

    return yield* stream.at({ workspace }).append(ops);
  });

const progress = (workspace: string, offset: string) => {
  const source = Ops.address({ workspace }).id;

  return {
    type: "progress",
    key: source,
    value: { stream: source, offset },
    headers: { operation: "upsert" },
  };
};

const items = (workspace: string) =>
  Effect.gen(function* () {
    return (yield* (yield* Notes).at({ workspace }).collect()).items;
  });

const rowsOf = (
  address: ReturnType<typeof Notes.address>,
  entries: ReadonlyArray<DurableState.Entry<typeof Notes.collections>>,
) => DurableState.changes(address, entries);

layer(host())((it) => {
  it.effect("get returns the unit's own write and undefined after remove", () =>
    Effect.gen(function* () {
      const workspace = "get";
      yield* append(workspace, [set("t1", "a", 1)]);
      yield* Projection.run(notes("unit-get").at({ workspace }));
      const seen: unknown[] = [];

      const binding = notes("unit-get", (rows) =>
        Effect.gen(function* () {
          // A key that was not loaded is read on its own.
          seen.push(yield* rows.get("note", "a"));
          yield* rows.load("note", ["b"]);
          seen.push(yield* rows.get("note", "b"));
          seen.push(yield* rows.upsert("note", note("a", 5)));
          seen.push(yield* rows.get("note", "a"));
          seen.push(yield* rows.remove("note", "a"));
          seen.push(yield* rows.get("note", "a"));
          seen.push(yield* rows.remove("note", "a"));
          seen.push(yield* rows.remove("note", "b"));
          seen.push(yield* rows.upsert("note", note("a", 6)));
          seen.push(rows.changes().length);
        }),
      ).at({ workspace });

      const last = yield* (yield* Ops).at({ workspace }).append([set("t2", "z", 0)]);
      yield* Projection.run(binding);
      expect(seen).toEqual([
        note("a", 1),
        undefined,
        true,
        note("a", 5),
        true,
        undefined,
        false,
        false,
        true,
        3,
      ]);

      const address = Notes.address({ workspace });

      expect((yield* items(workspace)).slice(2)).toEqual([
        ...rowsOf(address, [
          DurableState.upsert("note", note("a", 5)),
          DurableState.remove("note", "a"),
          DurableState.upsert("note", note("a", 6)),
        ]),
        progress(workspace, last.offset),
      ]);
    }),
  );

  it.effect("upsert of a row that the kernel appended in an earlier unit returns false", () =>
    Effect.gen(function* () {
      const workspace = "unchanged";
      yield* append(workspace, [set("t1", "a", 1), set("t1", "b", 2)]);
      yield* Projection.run(notes().at({ workspace }));
      const results: boolean[] = [];

      const binding = notes("unit-notes", (rows) =>
        Effect.gen(function* () {
          yield* rows.load("note", ["a", "b"]);
          // Rebuilt rows, in the event's key order and not the stored one.
          results.push(yield* rows.upsert("note", note("a", 1)));
          results.push(yield* rows.upsert("note", note("b", 2)));
          results.push(
            yield* rows.upsert("note", {
              editedBy: "editor",
              id: "b",
              tags: ["x", "y"],
              title: "note b",
              count: 2,
            }),
          );
        }),
      ).at({ workspace });

      const last = yield* (yield* Ops).at({ workspace }).append([set("t2", "a", 1)]);
      yield* Projection.run(binding);
      expect(results).toEqual([false, false, false]);
      // A unit with no changes still publishes its frontier row.
      const stream = yield* items(workspace);
      expect(stream).toHaveLength(4);
      expect(stream[3]).toEqual(progress(workspace, last.offset));
    }),
  );

  it.effect(
    "two writes of one key give two changes in order, and the frontier ends the same append",
    () =>
      Effect.gen(function* () {
        const workspace = "order";

        const last = yield* append(workspace, [
          set("t1", "a", 1),
          add("t2", "a", 2),
          set("t3", "b", 1),
          drop("t4", "b"),
        ]);

        const stream = yield* Notes;
        const id = Notes.address({ workspace }).id;
        const appends: string[] = [];

        yield* Projection.run(notes().at({ workspace })).pipe(
          Effect.provideService(Notes, {
            ...stream,
            wire: {
              ...stream.wire,
              append: (...args: Parameters<typeof stream.wire.append>) => {
                if (args[0] === id) appends.push(new TextDecoder().decode(args[1].data));

                return stream.wire.append(...args);
              },
            },
          }),
        );

        const expected = [
          ...rowsOf(Notes.address({ workspace }), [
            DurableState.upsert("note", note("a", 1), { headers: { txid: "t1" } }),
            DurableState.upsert("note", note("a", 3), { headers: { txid: "t2" } }),
            DurableState.upsert("note", note("b", 1), { headers: { txid: "t3" } }),
            DurableState.remove("note", "b", { headers: { txid: "t4" } }),
          ]),
          progress(workspace, last.offset),
        ];

        const decode = Schema.decodeEffect(Schema.fromJsonString(Schema.Unknown));
        expect(yield* Effect.forEach(appends, (text) => decode(text))).toEqual([expected]);
        expect(yield* items(workspace)).toEqual(expected);
      }),
  );

  it.effect(
    "a handler failure leaves the stream, the table head and a secondary table unchanged",
    () =>
      Effect.gen(function* () {
        const workspace = "rollback";
        yield* append(workspace, [set("t1", "a", 1)]);
        yield* Projection.run(notes("unit-rollback").at({ workspace }));
        yield* (yield* Ops).at({ workspace }).append([add("t2", "a", 1)]);
        const sql = yield* SqlClient.SqlClient;
        const store = yield* CheckpointStore;
        const id = Notes.address({ workspace }).id;
        let broken = true;

        const binding = notes("unit-rollback", (rows, ops) =>
          Effect.gen(function* () {
            yield* applyOps(rows, ops);
            yield* sql`INSERT INTO unit_test_index (id) VALUES (${workspace})`;

            if (broken) return yield* new Injected();

            return undefined;
          }),
        ).at({ workspace });

        const snapshot = (key: ProjectionKey) =>
          Effect.gen(function* () {
            return {
              messages:
                yield* sql`SELECT * FROM streamsy_messages WHERE stream_id = ${id} ORDER BY msg_offset`,
              rows: yield* sql`SELECT * FROM streamsy_state_rows WHERE stream_id = ${id}`,
              heads: yield* sql`SELECT * FROM streamsy_state_heads WHERE stream_id = ${id}`,
              index: yield* sql`SELECT * FROM unit_test_index`,
              checkpoint: yield* store.load(key),
            };
          });

        const before = yield* snapshot(binding);
        expect(Exit.isFailure(yield* Projection.run(binding).pipe(Effect.exit))).toBe(true);
        expect(yield* snapshot(binding)).toEqual(before);

        broken = false;
        yield* Projection.run(binding);
        yield* Projection.run(Table.at({ workspace }));
        expect((yield* Table.at({ workspace }).get("note", "a")).value).toEqual(note("a", 2));
        expect(yield* sql`SELECT * FROM unit_test_index`).toEqual([{ id: workspace }]);
      }),
  );

  it.effect("a missing unwrapped output is created", () =>
    Effect.gen(function* () {
      const workspace = "create";
      const stream = yield* Notes;
      yield* append(workspace, [set("t1", "a", 1)]);
      expect(yield* stream.at({ workspace }).head().pipe(Effect.flip)).toMatchObject({
        _tag: "StreamNotFound",
      });
      yield* Projection.run(notes().at({ workspace }));
      expect(yield* items(workspace)).toHaveLength(2);
    }),
  );

  it.effect(
    "a perGeneration output works when the table is bound with unit.generation, and is not recreated",
    () =>
      Effect.gen(function* () {
        const workspace = "generation";

        const counts = (generation: number) =>
          Projection.mapAccumBatch({
            id: "unit-generation",
            generation,
            params: { workspace: Schema.String },
            inputs: { ops: Ops },
            outputs: { notes: Projection.perGeneration(Generated, "rev") },
            transaction: true,
            state: { schema: Schema.Null, initial: null },
            mapAccumBatch: (state, batch, unit) =>
              Effect.gen(function* () {
                const rows = yield* StateTable.unit(
                  GeneratedTable.at({ workspace: unit.params.workspace, rev: unit.generation }),
                );

                for (const op of batch.ops.items) {
                  const count = (yield* rows.get("note", op.id))?.count ?? 0;
                  yield* rows.upsert("note", note(op.id, count + op.n));
                }

                return [state, { notes: rows.changes() }] as const;
              }),
          }).at({ workspace });

        yield* append(workspace, [add("t1", "a", 1)]);
        yield* Projection.run(counts(1));
        yield* (yield* Ops).at({ workspace }).append([add("t2", "a", 1)]);
        yield* Projection.run(counts(1));
        yield* Projection.run(counts(2));
        const one = GeneratedTable.at({ workspace, rev: 1 });
        const two = GeneratedTable.at({ workspace, rev: 2 });
        yield* Projection.run(one);
        yield* Projection.run(two);
        expect((yield* one.get("note", "a")).value).toEqual(note("a", 2));
        expect((yield* two.get("note", "a")).value).toEqual(note("a", 2));

        const stream = yield* Generated;
        yield* stream.at({ workspace, rev: 2 }).remove();
        yield* (yield* Ops).at({ workspace }).append([add("t3", "a", 1)]);
        expect(yield* Projection.run(counts(2)).pipe(Effect.flip)).toMatchObject({
          phase: "handler",
          reason: { _tag: "OutputRejected" },
        });
        expect(yield* stream.at({ workspace, rev: 2 }).head().pipe(Effect.flip)).toMatchObject({
          _tag: "StreamNotFound",
        });
      }),
  );

  it.effect("without a transaction the unit fails with unsupported-composition", () =>
    Effect.gen(function* () {
      const workspace = "producer";
      yield* append(workspace, [set("t1", "a", 1)]);

      const binding = Projection.mapAccumBatch({
        id: "unit-producer",
        params: { workspace: Schema.String },
        inputs: { ops: Ops },
        outputs: { notes: Notes },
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
      expect(yield* (yield* Notes).at({ workspace }).head().pipe(Effect.flip)).toMatchObject({
        _tag: "StreamNotFound",
      });
    }),
  );
});
