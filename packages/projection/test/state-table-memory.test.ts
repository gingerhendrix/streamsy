import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Deferred, Effect, Fiber, Layer, Schema } from "effect";
import { DurableState, MemoryStorage, Streamsy, ZERO_OFFSET } from "@streamsy/core";
import {
  CheckpointStore,
  Projection,
  StateTable,
  StateTableBackend,
  Transaction,
} from "@streamsy/projection";
import { compareCodePoints } from "../src/state-table-memory.ts";

const Row = Schema.Struct({ id: Schema.String, count: Schema.Finite });

class Board extends Streamsy.state<Board>()("StateTableMemory/Board", "state-memory/:id", {
  params: { id: Schema.String },
  collections: { issue: { schema: Row, key: "id" } },
}) {}

const BoardTable = StateTable.define(Board);

const host = Layer.mergeAll(
  CheckpointStore.layer,
  Transaction.layer,
  StateTableBackend.layerMemory,
).pipe(Layer.provideMerge(MemoryStorage.layer(Streamsy.group(Board))));

const params = { id: "main" };

const table = BoardTable.at(params);

const upsert = (id: string, count: number) => DurableState.upsert("issue", { id, count });

const append = (entries: ReadonlyArray<DurableState.Entry<typeof Board.collections>>) =>
  Effect.gen(function* () {
    const stream = yield* Board;
    const changes = DurableState.changes(Board.at(params), {}, entries);

    if (!Array.isReadonlyArrayNonEmpty(changes)) throw new Error("Expected changes");

    return yield* stream.append(params, changes);
  });

const keys = Effect.map(table.list("issue"), (page) => Array.map(page.rows, (row) => row.key));

const seed = Effect.gen(function* () {
  yield* Effect.flatMap(Board, (stream) => stream.create(params));
  const seeded = yield* append([upsert("a", 1)]);
  yield* Projection.run(table);
  expect(yield* table.offset()).toBe(seeded.offset);

  return seeded.offset;
});

const inTransaction = <A, E, R>(body: Effect.Effect<A, E, R>) =>
  Effect.flatMap(Transaction, (tx) => tx.withTransaction(body));

layer(host, { buildPerTest: true })((it) => {
  it.effect("a read outside a suspended unit sees committed rows, then the commit", () =>
    Effect.gen(function* () {
      const committed = yield* seed;
      const next = yield* append([upsert("b", 2), upsert("a", 5)]);
      const applied = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();

      const unit = yield* inTransaction(
        Effect.gen(function* () {
          yield* table.sync();
          // The unit reads its own writes.
          expect((yield* table.get("issue", "a")).value).toEqual({ id: "a", count: 5 });
          expect(yield* keys).toEqual(["a", "b"]);
          expect(yield* table.offset()).toBe(next.offset);

          // A fiber that the unit forks cannot join its transaction, so it sees committed rows.
          const forked = yield* Effect.forkChild(table.get("issue", "b"));
          expect((yield* Fiber.join(forked)).value).toBeUndefined();

          yield* Deferred.succeed(applied, undefined);
          yield* Deferred.await(release);
        }),
      ).pipe(Effect.forkChild);

      yield* Deferred.await(applied);
      // Read committed rows while the unit is open.
      expect(yield* table.get("issue", "a")).toEqual({
        offset: committed,
        value: { id: "a", count: 1 },
      });
      expect((yield* table.get("issue", "b")).value).toBeUndefined();
      expect((yield* table.getMany("issue", ["a", "b"])).rows).toEqual(
        new Map([["a", { id: "a", count: 1 }]]),
      );
      expect(yield* keys).toEqual(["a"]);

      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(unit);
      expect(yield* table.get("issue", "a")).toEqual({
        offset: next.offset,
        value: { id: "a", count: 5 },
      });
      expect(yield* keys).toEqual(["a", "b"]);
    }),
  );

  it.effect("a rolled-back unit leaves the committed rows and head", () =>
    Effect.gen(function* () {
      const committed = yield* seed;
      yield* append([upsert("b", 2), DurableState.remove("issue", "a")]);

      const failed = yield* inTransaction(
        Effect.gen(function* () {
          yield* table.sync();
          expect(yield* keys).toEqual(["b"]);

          return yield* Effect.fail("rollback" as const);
        }),
      ).pipe(Effect.flip);

      expect(failed).toBe("rollback");
      expect(yield* table.offset()).toBe(committed);
      expect(yield* keys).toEqual(["a"]);

      // A clear that rolls back keeps the rows too.
      yield* inTransaction(
        Effect.gen(function* () {
          yield* StateTable.clear(table);
          expect(yield* table.offset()).toBe(ZERO_OFFSET);

          return yield* Effect.fail("rollback" as const);
        }),
      ).pipe(Effect.flip);
      expect(yield* keys).toEqual(["a"]);
      expect(yield* table.offset()).toBe(committed);
    }),
  );

  it.effect("a write outside the owner's transaction fails with unsupported-composition", () =>
    Effect.gen(function* () {
      yield* seed;
      yield* append([upsert("b", 2)]);
      expect(yield* table.sync().pipe(Effect.flip)).toMatchObject({
        _tag: "ProjectionFault",
        phase: "process",
        reason: { _tag: "UnsupportedComposition" },
        isRetryable: false,
      });
      expect(yield* keys).toEqual(["a"]);
    }),
  );

  it.effect("layers over one owner share its rows", () =>
    Effect.gen(function* () {
      yield* seed;
      // A second backend layer over the same storage owner.
      const again = yield* Layer.build(StateTableBackend.layerMemory);
      expect(yield* keys.pipe(Effect.provideContext(again))).toEqual(["a"]);
    }),
  );
});

layer(host)((it) => {
  it.effect("compares keys by code point, which is UTF-8 byte order", () =>
    Effect.sync(() => {
      const [emoji, privateUse, lastBmp] = ["\u{1F600}", "\uE000", "\uFFFF"];
      // UTF-16 code units put U+1F600 (a surrogate pair) before U+E000.
      expect(emoji < privateUse).toBe(true);
      expect(compareCodePoints(emoji, privateUse)).toBeGreaterThan(0);
      expect(compareCodePoints(lastBmp, emoji)).toBeLessThan(0);
      expect(compareCodePoints("a", "ab")).toBeLessThan(0);
      expect(compareCodePoints("é", "é")).toBe(0);
      expect(compareCodePoints("Z", "a")).toBeLessThan(0);
    }),
  );
});
