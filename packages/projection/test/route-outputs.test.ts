import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Cause, Effect, Exit, Schema, Stream } from "effect";
import { DurableState, Offset, type StorageOwner, Streamsy, ZERO_OFFSET } from "@streamsy/core";
import { Commit, Projection } from "@streamsy/projection";
import { layerSqlite } from "./support/sqlite.ts";
import { memoryHost } from "./support/memory-host.ts";
import * as Families from "./support/families.ts";

class Input extends Streamsy.json<Input>()("multi/Input", "multi/input/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Board extends Streamsy.state<Board>()("multi/Board", "multi/board/:id", {
  params: { id: Schema.String },
  collections: {
    card: { schema: Schema.Struct({ id: Schema.String, title: Schema.String }), key: "id" },
    count: {
      schema: Schema.Struct({ number: Schema.Finite, total: Schema.FiniteFromString }),
      key: "number",
    },
  },
}) {}

// Widen both commits to the services of either.
const commits: ReadonlyArray<
  typeof Commit.producer extends Commit.Commit<infer A, never, infer Q>
    ? Commit.Commit<A, never, Q | StorageOwner>
    : never
> = [Commit.transaction, Commit.producer];

for (const commit of commits) {
  layer(Families.withFamilies(layerSqlite(), Input, Board))((it) => {
    it.effect(`${commit.name}: one output routes ordered changes to two collections`, () =>
      Effect.gen(function* () {
        const params = { id: "one" };
        const input = yield* Input;
        const board = yield* Board;
        yield* input.at(params).create();
        yield* board.at(params).create();
        yield* input.at(params).append([2]);

        const declaration = Projection.emit({
          id: "multi",
          params: { id: Schema.String },
          inputs: { input: Input },
          outputs: { renamed: Board },
          commit,
          emit: ({ item }) => ({
            renamed: [
              DurableState.upsert("card", { id: "a", title: "A" }),
              DurableState.upsert("count", { number: 7, total: item }),
              DurableState.remove("card", "old"),
              DurableState.remove("count", 8),
            ],
          }),
        });

        expect("outputs" in declaration).toBe(false);
        expect("outputs" in declaration.at(params)).toBe(false);
        yield* Projection.run(declaration.at(params));
        yield* Projection.run(declaration.at(params));
        const batches = yield* Stream.runCollect(board.at(params).read());
        expect(Array.flatMap(batches, (batch) => batch.items)).toEqual([
          {
            type: "card",
            key: "a",
            value: { id: "a", title: "A" },
            headers: { operation: "upsert" },
          },
          {
            type: "count",
            key: "7",
            value: { number: 7, total: 2 },
            headers: { operation: "upsert" },
          },
          { type: "card", key: "old", headers: { operation: "delete" } },
          { type: "count", key: "8", headers: { operation: "delete" } },
        ]);
      }),
    );

    it.effect(`${commit.name}: a State output writes controls between its changes`, () =>
      Effect.gen(function* () {
        const params = { id: "controls" };
        const input = yield* Input;
        const board = yield* Board;
        yield* input.at(params).create();
        yield* board.at(params).create();
        yield* input.at(params).append([3]);

        const declaration = Projection.emit({
          id: "controls",
          params: { id: Schema.String },
          inputs: { input: Input },
          outputs: { board: Board },
          commit,
          emit: ({ item }) => ({
            board: [
              DurableState.reset(),
              DurableState.snapshotStart(),
              DurableState.upsert("count", { number: item, total: item }),
              DurableState.snapshotEnd({ offset: Offset.make("own") }),
            ],
          }),
        });

        yield* Projection.run(declaration.at(params));
        const batches = yield* Stream.runCollect(board.at(params).read());
        expect(Array.flatMap(batches, (batch) => batch.items)).toEqual([
          { headers: { control: "reset" } },
          { headers: { control: "snapshot-start" } },
          {
            type: "count",
            key: "3",
            value: { number: 3, total: 3 },
            headers: { operation: "upsert" },
          },
          { headers: { control: "snapshot-end", offset: "own" } },
        ]);
      }),
    );
  });
}

layer(Families.withFamilies(memoryHost(), Input, Board))((it) => {
  it.effect("an invalid runtime collection dies without advancing the checkpoint", () =>
    Effect.gen(function* () {
      const params = { id: "bad" };
      const input = yield* Input;
      yield* input.at(params).create();
      yield* input.at(params).append([1]);

      const projection = Projection.emit({
        id: "invalid-collection",
        inputs: { input: Input.at(params) },
        outputs: { board: Board.at(params) },
        commit: Commit.producer,
        // @ts-expect-error runtime callers can bypass the declared collection names
        emit: () => ({ board: [DurableState.remove("missing", "a")] }),
      }).singleton;

      // The handler type allows only declared collections, so this is a defect.
      const exit = yield* Projection.run(projection).pipe(Effect.exit);
      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      expect(Cause.pretty(Exit.isFailure(exit) ? exit.cause : Cause.empty)).toContain(
        "invalid row change for output board",
      );
      expect((yield* Projection.read(projection)).offsets.input).toBe(ZERO_OFFSET);
    }),
  );
});
