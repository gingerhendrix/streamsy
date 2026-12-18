import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Context, Effect, Layer, Option, Schema, Stream } from "effect";
import { TestClock } from "effect/testing";
import {
  DurableState,
  MemoryStorage,
  Offset,
  StorageOwner,
  StreamId,
  Streamsy,
} from "../../src/index.ts";
import { decorateOwner, ownerParts, ZERO_OFFSET } from "../../src/internal/index.ts";
import { Protocol, StreamsWriter } from "../../src/protocol/index.ts";

const Row = Schema.Struct({ id: Schema.String, n: Schema.Finite });

class Rows extends Streamsy.state<Rows>()("Compact/Rows", "rows/:id", {
  params: { id: Schema.String },
  collections: { row: { schema: Row, key: "id" } },
}) {}

const group = Streamsy.group(Rows);

const offsetAt = (sequence: number, sub = 0) =>
  Offset.make(`${String(sequence).padStart(16, "0")}_${String(sub).padStart(16, "0")}`);

const row = (id: number | string, n = 1) => DurableState.upsert("row", { id: String(id), n });

const address = (id: string) => Rows.address({ id });

/** Create a stream with one message for each entry. */
const start = (
  id: string,
  entries: Array.NonEmptyReadonlyArray<DurableState.Entry<typeof Rows.collections>>,
) =>
  Effect.gen(function* () {
    const stream = (yield* Rows).at({ id });
    yield* stream.create();
    yield* stream.append(DurableState.changes(address(id), entries));

    return stream;
  });

const stored = (id: string) =>
  Effect.gen(function* () {
    const { storage } = ownerParts(yield* StorageOwner);

    return Array.map(
      yield* storage.messages(address(id).id, {}),
      ({ offset, data }) => [offset, new TextDecoder().decode(data)] as const,
    );
  });

const refusal = <A, E extends { readonly _tag: string }, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.map(Effect.flip(effect), ({ _tag }) => _tag);

for (const constrained of [false, true])
  layer(MemoryStorage.layer(group, { constrained }).pipe(Layer.provideMerge(TestClock.layer())))(
    `compact, constrained: ${constrained}`,
    (it) => {
      it.effect("stores the snapshot at `through` and keeps the last txid of each row", () =>
        Effect.gen(function* () {
          const stream = yield* start("shape", [
            DurableState.upsert("row", { id: "a", n: 1 }, { headers: { txid: "t1" } }),
            DurableState.upsert("row", { id: "b", n: 1 }, { headers: { txid: "t2" } }),
            DurableState.upsert("row", { id: "a", n: 2 }, { headers: { txid: "t3" } }),
            DurableState.remove("row", "b", { headers: { txid: "t4" } }),
            row("c"),
            row("d"),
          ]);

          const before = yield* stored("shape");
          expect(yield* stream.compact({ through: offsetAt(5) })).toEqual({ removed: 5 });
          expect(yield* stored("shape")).toEqual([
            [offsetAt(4, 1), `{"headers":{"control":"reset"}}`],
            [offsetAt(4, 2), `{"headers":{"control":"snapshot-start"}}`],
            [offsetAt(4, 3), before[2]![1]],
            [offsetAt(4, 4), before[4]![1]],
            [offsetAt(5), `{"headers":{"control":"snapshot-end"}}`],
            before[5],
          ]);
          expect(before[2]![1]).toContain(`"txid":"t3"`);
        }),
      );

      it.effect("a stream with no live row becomes an empty snapshot", () =>
        Effect.gen(function* () {
          const stream = yield* start("empty", [row("a"), DurableState.remove("row", "a")]);
          expect(yield* stream.compact({ through: offsetAt(2) })).toEqual({ removed: 2 });
          expect(Array.map(yield* stored("empty"), ([offset]) => offset)).toEqual([
            offsetAt(1, 1),
            offsetAt(1, 2),
            offsetAt(2),
          ]);
          yield* stream.append(DurableState.changes(address("empty"), [row("b")]));
          expect(yield* stream.compact({ through: offsetAt(3) })).toEqual({ removed: 4 });
        }),
      );

      it.effect("refuses a `through` that is not a message offset and accepts one below all", () =>
        Effect.gen(function* () {
          const stream = yield* start("offsets", [row("a"), row("b"), row("c")]);
          const before = yield* stored("offsets");

          for (const through of [offsetAt(4), offsetAt(2, 1), Offset.make("other-server")])
            expect(yield* refusal(stream.compact({ through }))).toBe("InvalidTrimRequest");

          expect(yield* stream.compact({ through: ZERO_OFFSET })).toEqual({ removed: 0 });
          expect(yield* stored("offsets")).toEqual(before);
          const fresh = (yield* Rows).at({ id: "nothing" });
          yield* fresh.create();
          expect(yield* fresh.compact({ through: ZERO_OFFSET })).toEqual({ removed: 0 });
          expect(yield* refusal(fresh.compact({ through: offsetAt(1) }))).toBe(
            "InvalidTrimRequest",
          );
        }),
      );

      it.effect("refuses an open snapshot, and a message that is not a State message", () =>
        Effect.gen(function* () {
          const open = yield* start("open", [
            row("a"),
            DurableState.snapshotStart(),
            row("b"),
            DurableState.reset(),
            row("c"),
          ]);

          expect(yield* refusal(open.compact({ through: offsetAt(3) }))).toBe("InvalidTrimRequest");
          // A reset closes the snapshot.
          expect(yield* open.compact({ through: offsetAt(4) })).toEqual({ removed: 4 });

          const broken = yield* start("broken", [row("a")]);
          yield* broken.wire.append(address("broken").id, {
            contentType: "application/json",
            data: new TextEncoder().encode(`[{"type":"row","key":"b"},{"type":"row"}]`),
          });
          const before = yield* stored("broken");
          const error = yield* Effect.flip(broken.compact({ through: offsetAt(3) }));
          expect(error._tag).toBe("InvalidTrimRequest");
          expect(error.message).toContain(offsetAt(2));
          expect(yield* stored("broken")).toEqual(before);
          expect(yield* broken.compact({ through: offsetAt(1) })).toEqual({ removed: 1 });
        }),
      );

      it.effect("leaves the tail, `closed` and the TTL alone, and fails on a missing stream", () =>
        Effect.gen(function* () {
          const stream = (yield* Rows).at({ id: "lifecycle" });
          yield* stream.create({ ttlSeconds: 10 });
          yield* stream.append(
            DurableState.changes(address("lifecycle"), [row("a"), row("a", 2)]),
            {
              close: true,
            },
          );
          const { storage } = ownerParts(yield* StorageOwner);
          const before = yield* storage.record(address("lifecycle").id);
          yield* TestClock.adjust("5 seconds");
          expect(yield* stream.compact({ through: offsetAt(2) })).toEqual({ removed: 2 });
          // Only the trim point changes.

          const { horizon, ...after } = Option.getOrThrow(
            yield* storage.record(address("lifecycle").id),
          );

          expect(horizon).toBe(offsetAt(1, 1));
          expect(Option.some(after)).toEqual(before);
          yield* TestClock.adjust("6 seconds");
          expect(yield* refusal(stream.compact({ through: offsetAt(2) }))).toBe("StreamNotFound");
        }),
      );

      it.effect("refuses a fork, and a fork of a compacted stream", () =>
        Effect.gen(function* () {
          const source = yield* start("source", [row("a"), row("a", 2), row("b")]);
          const rows = yield* Rows;
          yield* rows.at({ id: "child" }).fork({ id: "source" });
          expect(yield* refusal(rows.at({ id: "child" }).compact({ through: offsetAt(1) }))).toBe(
            "InvalidTrimRequest",
          );

          // Copy storage gives a fork its own messages, so the source has no live fork there.
          if (!constrained)
            expect(yield* refusal(source.compact({ through: offsetAt(2) }))).toBe(
              "InvalidTrimRequest",
            );
          yield* rows.at({ id: "child" }).remove();
          yield* source.compact({ through: offsetAt(2) });

          for (const forkOffset of [undefined, ZERO_OFFSET, offsetAt(1, 2), offsetAt(3)])
            expect(
              yield* refusal(
                rows
                  .at({ id: "late" })
                  .fork({ id: "source" }, forkOffset === undefined ? {} : { forkOffset }),
              ),
            ).toBe("CreateConflict");

          expect(yield* refusal(rows.at({ id: "late" }).head())).toBe("StreamNotFound");
        }),
      );

      it.effect("another compact during the plan does not change the result", () =>
        Effect.gen(function* () {
          const owner = yield* StorageOwner;
          const { storage } = ownerParts(owner);
          const writer = yield* Effect.map(Rows, ({ wire }) => wire);

          // The plan reads pages of 1000. The other compact commits before its second page.
          for (const other of [400, 1_000, 1_200, 1_500, 1_600]) {
            const name = `paged-${other}`;
            // 100 rows, so that each compact has live rows on both sides of the page end.
            yield* start(name, [row(0), ...Array.makeBy(1_599, (n) => row(n % 100, n))]);
            const { id } = address(name);
            const through = offsetAt(1_500);
            let pending = true;

            const decorated = decorateOwner(owner, {
              storage: {
                ...storage,
                messages: (stream, window) =>
                  Effect.suspend(() => {
                    if (!pending || window.limit !== 1_000 || window.after === undefined)
                      return Effect.void;
                    pending = false;

                    return Effect.orDie(writer.compact(id, { through: offsetAt(other) }));
                  }).pipe(Effect.andThen(storage.messages(stream, window))),
              },
            });

            const context = yield* Layer.build(
              Protocol.layer().pipe(Layer.provide(Layer.succeed(StorageOwner, decorated))),
            );

            const { removed } = yield* Context.get(context, StreamsWriter).compact(id, { through });
            expect(pending).toBe(false);
            expect(removed > 0).toBe(other < 1_500);

            const { items } = yield* (yield* Rows).at({ id: name }).collect();
            const last = new Map<string, number>();

            for (const item of items) if ("value" in item) last.set(item.key, item.value.n);

            expect(last).toEqual(
              new Map(Array.makeBy(100, (n) => [String(n), n === 99 ? 1_499 : 1_500 + n])),
            );
          }
        }),
      );
    },
  );

layer(MemoryStorage.layer(group, { readLimit: 2 }))((it) => {
  it.effect("a follower at the tail never sees the snapshot", () =>
    Effect.gen(function* () {
      const stream = yield* start("live", [row("a"), row("a", 2)]);
      yield* stream.compact({ through: offsetAt(2) });
      yield* stream.append(DurableState.changes(address("live"), [row("b")]));

      const seen = yield* stream
        .follow({ offset: offsetAt(2) })
        .pipe(Stream.take(1), Stream.runCollect);

      expect(Array.flatMap(seen, ({ items }) => items)).toHaveLength(1);
    }),
  );

  it.effect(
    "a reader below the compact gets OffsetGone, and a read from the start the snapshot",
    () =>
      Effect.gen(function* () {
        const stream = yield* start("behind", [row("a"), row("b"), row("a", 2), row("c")]);
        expect(yield* stream.compact({ through: offsetAt(3) })).toEqual({ removed: 3 });
        const { wire } = stream;
        const { id } = address("behind");

        // The trim point is the first message of the snapshot (`REF-sg4su2`, `REF-v94fdp`).
        for (const offset of [ZERO_OFFSET, offsetAt(1), offsetAt(1, 7), offsetAt(2)])
          expect(yield* Effect.flip(wire.read(id, { offset }))).toMatchObject({
            _tag: "OffsetGone",
            offset,
            earliest: offsetAt(2, 1),
          });
        expect(yield* Effect.flip(wire.readNext(id, { offset: offsetAt(1) }))).toMatchObject({
          _tag: "OffsetGone",
        });
        expect(
          yield* Effect.flip(stream.follow({ offset: offsetAt(1) }).pipe(Stream.runCollect)),
        ).toMatchObject({ _tag: "OffsetGone" });

        // From the start: `reset`, `snapshot-start`, b, a=2, `snapshot-end`, then c.
        const all = yield* stream.follow().pipe(
          Stream.takeUntil(({ upToDate }) => upToDate),
          Stream.runCollect,
        );

        expect(
          Array.flatMap(all, ({ items }) =>
            Array.map(items, (item) =>
              "type" in item
                ? `${item.key}=${"value" in item ? item.value.n : "-"}`
                : item.headers.control,
            ),
          ),
        ).toEqual(["reset", "snapshot-start", "b=1", "a=2", "snapshot-end", "c=1"]);

        // A reader part way through the snapshot reads on.
        expect((yield* wire.read(id, { offset: offsetAt(2, 2) })).messages).toHaveLength(2);
      }),
  );
});

/** A State handle keeps the rows. A handle of facts has no rows, so it has `trim` as well. */
class Facts extends Streamsy.json<Facts>()("Compact/Facts", "facts", { schema: Schema.String }) {}

layer(MemoryStorage.layer(Streamsy.group(Facts)))((it) => {
  it.effect("a State compact refuses a stream of facts", () =>
    Effect.gen(function* () {
      const facts = (yield* Facts).singleton;
      yield* facts.create();
      const { offset } = yield* facts.append(["a"]);

      // The wire takes any id, but the messages must be State messages.
      const error = yield* Effect.flip(
        facts.wire.compact(StreamId.make("facts"), { through: offset }),
      );

      expect(error._tag).toBe("InvalidTrimRequest");
    }),
  );
});

layer(MemoryStorage.layer(group))((it) => {
  it.effect("the handle of a State declaration has no trim", () =>
    Effect.gen(function* () {
      const rows = (yield* Rows).at({ id: "a" });
      // @ts-expect-error -- a trim could remove the last upsert of a live row
      expect(rows.trim).toBeUndefined();
    }),
  );
});
