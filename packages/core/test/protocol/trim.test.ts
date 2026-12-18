// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
/* oxlint-disable typescript/no-misused-spread -- StreamRecord is plain data, and a spread Stored is a case under test. */
import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Context, Deferred, Effect, Fiber, Layer, Schema, Stream } from "effect";
import { TestClock } from "effect/testing";
import {
  DurableState,
  MemoryStorage,
  Offset,
  StorageOwner,
  StreamId,
  Streamsy,
  type StorageShape,
} from "../../src/index.ts";
import { decorateOwner, ownerParts, ZERO_OFFSET } from "../../src/internal/index.ts";
import { Protocol, StreamsReader, StreamsWriter } from "../../src/protocol/index.ts";

const Fact = Schema.Struct({ n: Schema.Finite, sum: Schema.optionalKey(Schema.Boolean) });

type Fact = typeof Fact.Type;

class Facts extends Streamsy.json<Facts>()("Trim/Facts", "facts/:id", {
  params: { id: Schema.String },
  schema: Fact,
}) {}

class Blobs extends Streamsy.bytes<Blobs>()("Trim/Blobs", "blobs/:id", {
  params: { id: Schema.String },
}) {}

class Rows extends Streamsy.state<Rows>()("Trim/Rows", "rows/:id", {
  params: { id: Schema.String },
  collections: {
    row: { schema: Schema.Struct({ id: Schema.String, n: Schema.Finite }), key: "id" },
  },
}) {}

const group = Streamsy.group(Facts, Blobs, Rows);

const offsetAt = (sequence: number, sub = 0) =>
  Offset.make(`${String(sequence).padStart(16, "0")}_${String(sub).padStart(16, "0")}`);

const idOf = (id: string) => Facts.address({ id }).id;

/** Create a stream with the facts 1 to `count`. */
const start = (id: string, count: number) =>
  Effect.gen(function* () {
    const stream = (yield* Facts).at({ id });
    yield* stream.create();

    if (count > 0) yield* stream.append(Array.makeBy(count, (index) => ({ n: index + 1 })));

    return stream;
  });

const stored = (id: StreamId) =>
  Effect.gen(function* () {
    const { storage } = ownerParts(yield* StorageOwner);

    return Array.map(
      yield* storage.messages(id, {}),
      ({ offset, data }) => [offset, new TextDecoder().decode(data)] as const,
    );
  });

const recordOf = (id: StreamId) =>
  Effect.gen(function* () {
    const { storage } = ownerParts(yield* StorageOwner);

    return yield* Effect.fromOption(yield* storage.record(id));
  });

const refusal = <A, E extends { readonly _tag: string }, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.map(Effect.flip(effect), ({ _tag }) => _tag);

const numbers = (messages: ReadonlyArray<{ readonly data: Uint8Array }>) =>
  Array.map(
    messages,
    ({ data }) => Schema.decodeUnknownSync(Fact)(JSON.parse(new TextDecoder().decode(data))).n,
  );

/** A reader and a writer over the test's storage, with some of its functions replaced. */
const over = (decorate: (storage: StorageShape) => Partial<StorageShape>) =>
  Effect.gen(function* () {
    const owner = yield* StorageOwner;
    const { storage } = ownerParts(owner);

    const context = yield* Layer.build(
      Protocol.layer().pipe(
        Layer.provide(
          Layer.succeed(
            StorageOwner,
            decorateOwner(owner, { storage: { ...storage, ...decorate(storage) } }),
          ),
        ),
      ),
    );

    return {
      reader: Context.get(context, StreamsReader),
      writer: Context.get(context, StreamsWriter),
    };
  });

/** Run `effect` before the call of `messages` that `at` selects, once. */
const beforeMessages =
  (
    effect: Effect.Effect<unknown, { readonly _tag: string }>,
    at: (window: Parameters<StorageShape["messages"]>[1]) => boolean = () => true,
  ) =>
  (storage: StorageShape): Partial<StorageShape> => {
    let pending = true;

    return {
      messages: (id, window) =>
        Effect.suspend(() => {
          if (!pending || !at(window)) return Effect.void;
          pending = false;

          return Effect.orDie(effect);
        }).pipe(Effect.andThen(storage.messages(id, window))),
    };
  };

for (const constrained of [false, true])
  layer(MemoryStorage.layer(group, { constrained }).pipe(Layer.provideMerge(TestClock.layer())))(
    `trim and custom compact, constrained: ${constrained}`,
    (it) => {
      it.effect("trim removes the messages at or below `through`, and a repeat removes none", () =>
        Effect.gen(function* () {
          const stream = yield* start("trim", 5);
          const before = yield* recordOf(idOf("trim"));
          expect(yield* stream.trim({ through: offsetAt(3) })).toEqual({ removed: 3 });
          expect(yield* stored(idOf("trim"))).toEqual([
            [offsetAt(4), `{"n":4}`],
            [offsetAt(5), `{"n":5}`],
          ]);
          expect(yield* recordOf(idOf("trim"))).toEqual({ ...before, horizon: offsetAt(2, 1) });

          for (const through of [offsetAt(3), offsetAt(2), offsetAt(2, 7), ZERO_OFFSET])
            expect(yield* stream.trim({ through })).toEqual({ removed: 0 });

          // Through the tail: no message is left, and each offset up to the tail stays valid.
          expect(yield* stream.trim({ through: offsetAt(5) })).toEqual({ removed: 2 });
          expect(yield* stored(idOf("trim"))).toEqual([]);

          for (const through of [offsetAt(5), offsetAt(1)])
            expect(yield* stream.trim({ through })).toEqual({ removed: 0 });
          expect(yield* refusal(stream.trim({ through: offsetAt(6) }))).toBe("InvalidTrimRequest");
          expect((yield* stream.append([{ n: 6 }])).offset).toBe(offsetAt(6));
        }),
      );

      it.effect("refuses a `through` beyond the tail and one between two messages", () =>
        Effect.gen(function* () {
          const stream = yield* start("offsets", 3);

          for (const through of [offsetAt(4), offsetAt(2, 1), Offset.make("other-server")])
            expect(yield* refusal(stream.trim({ through }))).toBe("InvalidTrimRequest");
          yield* stream.trim({ through: offsetAt(1) });
          expect(yield* refusal(stream.trim({ through: offsetAt(2, 1) }))).toBe(
            "InvalidTrimRequest",
          );
          expect(yield* stored(idOf("offsets"))).toHaveLength(2);
        }),
      );

      it.effect("`replace` filters, and the kept messages keep their bytes", () =>
        Effect.gen(function* () {
          const stream = (yield* Facts).at({ id: "filter" });
          yield* stream.create();

          // Bytes that an encode of the decoded item would not give.
          yield* stream.wire.append(idOf("filter"), {
            contentType: "application/json",
            data: new TextEncoder().encode(
              `[{"n":1},{"n":2,"extra":"\\u0000 \\"'\\\\"},{"n":3},{"n": 4e0}]`,
            ),
          });
          const before = yield* stored(idOf("filter"));

          expect(
            yield* stream.compact({
              through: offsetAt(4),
              replace: Stream.filter(({ item }) => item.n % 2 === 0),
            }),
          ).toEqual({ removed: 4 });
          expect(yield* stored(idOf("filter"))).toEqual([
            [offsetAt(3, 1), before[1]?.[1]],
            [offsetAt(4), before[3]?.[1]],
          ]);
          expect((yield* recordOf(idOf("filter"))).horizon).toBe(offsetAt(3, 1));
        }),
      );

      it.effect("`replace` summarises, and a second compact folds the earlier head again", () =>
        Effect.gen(function* () {
          const stream = yield* start("ledger", 4);

          const total = (through: Offset) =>
            stream.compact({
              through,
              replace: (messages) =>
                Stream.fromEffect(
                  Stream.runFold(
                    messages,
                    () => 0,
                    (sum, { item }) => sum + item.n,
                  ).pipe(Effect.map((n) => ({ item: { n, sum: true } }))),
                ),
            });

          expect(yield* total(offsetAt(3))).toEqual({ removed: 3 });
          expect(yield* stored(idOf("ledger"))).toEqual([
            [offsetAt(3), `{"n":6,"sum":true}`],
            [offsetAt(4), `{"n":4}`],
          ]);
          // The head is one message at `through`, so only the trim point shows the repeat.
          expect(yield* total(offsetAt(3))).toEqual({ removed: 0 });
          yield* stream.append([{ n: 5 }]);
          expect(yield* total(offsetAt(5))).toEqual({ removed: 3 });
          expect(yield* stored(idOf("ledger"))).toEqual([[offsetAt(5), `{"n":15,"sum":true}`]]);
        }),
      );

      it.effect("`replace` can return nothing, or only its last message", () =>
        Effect.gen(function* () {
          const none = yield* start("none", 3);
          expect(
            yield* none.compact({ through: offsetAt(2), replace: () => Stream.empty }),
          ).toEqual({ removed: 2 });
          expect(yield* stored(idOf("none"))).toEqual([[offsetAt(3), `{"n":3}`]]);
          expect((yield* recordOf(idOf("none"))).horizon).toBe(offsetAt(1, 1));

          const last = yield* start("last", 3);
          expect(
            yield* last.compact({ through: offsetAt(3), replace: Stream.takeRight(1) }),
          ).toEqual({ removed: 3 });
          expect(yield* stored(idOf("last"))).toEqual([[offsetAt(3), `{"n":3}`]]);
          expect((yield* recordOf(idOf("last"))).horizon).toBe(offsetAt(2, 1));
        }),
      );

      it.effect("the error and the services of `replace` reach the caller", () =>
        Effect.gen(function* () {
          class Limit extends Context.Service<Limit, number>()("Trim/Limit") {}

          const stream = yield* start("fails", 3);
          const before = [yield* stored(idOf("fails")), yield* recordOf(idOf("fails"))];

          const error = yield* Effect.flip(
            stream.compact({
              through: offsetAt(2),
              replace: (messages) => Stream.concat(messages, Stream.fail("no" as const)),
            }),
          );

          expect(error).toBe("no");

          const defect = yield* Effect.exit(
            stream.compact({
              through: offsetAt(2),
              replace: (): Stream.Stream<never> => {
                throw new Error("boom");
              },
            }),
          );

          expect(defect._tag).toBe("Failure");
          expect([yield* stored(idOf("fails")), yield* recordOf(idOf("fails"))]).toEqual(before);

          expect(
            yield* stream
              .compact({
                through: offsetAt(3),
                replace: Stream.filterEffect(({ item }) =>
                  Effect.map(Limit, (limit) => item.n > limit),
                ),
              })
              .pipe(Effect.provideService(Limit, 2)),
          ).toEqual({ removed: 3 });
          expect(yield* stored(idOf("fails"))).toEqual([[offsetAt(3), `{"n":3}`]]);
        }),
      );

      it.effect(
        "a message that does not decode fails the compact, even if `replace` hides it",
        () =>
          Effect.gen(function* () {
            const stream = yield* start("broken", 1);
            yield* stream.wire.append(idOf("broken"), {
              contentType: "application/json",
              data: new TextEncoder().encode(`[{"m":2},{"n":3}]`),
            });

            for (const replace of [
              (messages: Stream.Stream<Streamsy.Stored<Fact>>) => messages,
              (messages: Stream.Stream<Streamsy.Stored<Fact>>) =>
                messages.pipe(Stream.catchCause(() => Stream.empty)),
            ]) {
              const error = yield* Effect.flip(stream.compact({ through: offsetAt(3), replace }));
              expect(error).toMatchObject({ _tag: "InvalidTrimRequest" });
              expect(String(error)).toContain(offsetAt(2));
            }

            expect(yield* stored(idOf("broken"))).toHaveLength(3);
            // `trim` reads no message.
            expect(yield* stream.trim({ through: offsetAt(3) })).toEqual({ removed: 3 });
          }),
      );

      it.effect("only a `Stored` value of this call is copied", () =>
        Effect.gen(function* () {
          const other = yield* start("stored-other", 3);
          const foreign: Array<Streamsy.Stored<Fact>> = [];
          yield* other.compact({
            through: offsetAt(1),
            replace: Stream.tap((message) => Effect.sync(() => void foreign.push(message))),
          });

          const stream = (yield* Facts).at({ id: "stored" });
          yield* stream.create();
          yield* stream.wire.append(idOf("stored"), {
            contentType: "application/json",
            data: new TextEncoder().encode(`[{"n":7,"x":1},{"n":8,"x":2}]`),
          });

          yield* stream.compact({
            through: offsetAt(2),
            replace: Stream.flatMap((message) =>
              message.item.n === 8
                ? Stream.empty
                : Stream.make(
                    message,
                    // Twice: stored twice.
                    message,
                    // A spread and a changed one are new messages, without the unknown key.
                    { ...message },
                    { ...message, item: { n: 70 } },
                    ...foreign,
                  ),
            ),
          });
          expect(Array.map(yield* stored(idOf("stored")), ([, data]) => data)).toEqual([
            `{"n":7,"x":1}`,
            `{"n":7,"x":1}`,
            `{"n":7}`,
            `{"n":70}`,
            // From the other stream, whose message 1 has the same offset as a message here.
            `{"n":1}`,
          ]);
          expect(foreign[0]).toBeInstanceOf(Streamsy.Stored);
          expect(Object.isFrozen(foreign[0])).toBe(true);
        }),
      );

      it.effect("works on a bytes stream", () =>
        Effect.gen(function* () {
          const stream = (yield* Blobs).at({ id: "a" });
          yield* stream.create();
          yield* stream.append([new Uint8Array([1])]);
          yield* stream.append([new Uint8Array([2])]);
          yield* stream.append([new Uint8Array([3])]);
          yield* stream.compact({
            through: offsetAt(2),
            replace: (messages) =>
              Stream.concat(
                Stream.make({ item: new Uint8Array([9, 9]) }),
                Stream.drop(messages, 1),
              ),
          });
          const { items } = yield* stream.collect();
          expect(Array.map(items, (item) => [...item])).toEqual([[9, 9], [2], [3]]);
          expect(yield* stream.trim({ through: offsetAt(3) })).toEqual({ removed: 3 });
        }),
      );

      it.effect("a read below the trim point fails, and any other read gives what is left", () =>
        Effect.gen(function* () {
          const stream = yield* start("reads", 6);
          yield* stream.compact({
            through: offsetAt(4),
            replace: Stream.filter(({ item }) => item.n !== 2),
          });
          // The head is at 3_1, 3_2 and 4, so the trim point is 3_1.
          const id = idOf("reads");
          const { read, readNext } = stream.wire;
          const options = { waitFor: "1 second", touch: false } as const;

          for (const offset of [ZERO_OFFSET, offsetAt(1), offsetAt(3)])
            for (const result of [
              read(id, { offset }),
              readNext(id, { offset }),
              readNext(id, { ...options, offset }),
            ])
              expect(yield* Effect.flip(result)).toMatchObject({
                _tag: "OffsetGone",
                id,
                offset,
                earliest: offsetAt(3, 1),
              });

          for (const [offset, expected] of [
            [undefined, [1, 3, 4, 5, 6]],
            ["-1", [1, 3, 4, 5, 6]],
            [offsetAt(3, 1), [3, 4, 5, 6]],
            [offsetAt(3, 2), [4, 5, 6]],
            [offsetAt(4), [5, 6]],
            [offsetAt(5), [6]],
            [offsetAt(6), []],
            ["now", []],
          ] as const) {
            const result = yield* read(id, offset === undefined ? {} : { offset });
            expect(numbers(result.messages)).toEqual(expected);
            expect(result).toMatchObject({ nextOffset: offsetAt(6), upToDate: true });
          }

          expect(numbers((yield* readNext(id, { offset: "-1" })).messages)).toEqual([
            1, 3, 4, 5, 6,
          ]);
        }),
      );

      it.effect("a read of a stream with no message left", () =>
        Effect.gen(function* () {
          const stream = yield* start("bare", 3);
          yield* stream.trim({ through: offsetAt(3) });
          const id = idOf("bare");

          for (const offset of ["-1", "now", offsetAt(3)] as const)
            expect(yield* stream.wire.read(id, { offset })).toEqual({
              contentType: "application/json",
              messages: [],
              nextOffset: offsetAt(3),
              upToDate: true,
              closed: false,
            });
          expect(yield* refusal(stream.wire.read(id, { offset: offsetAt(2) }))).toBe("OffsetGone");
          expect((yield* stream.head()).offset).toBe(offsetAt(3));
        }),
      );

      it.effect("`readNext` from the start never fails with OffsetGone, parked or not", () =>
        Effect.gen(function* () {
          const id = idOf("parked");

          for (const offset of ["-1", "now"] as const) {
            const stream = yield* start("parked", 3);
            yield* stream.trim({ through: offsetAt(3) });
            const waiting = yield* Effect.forkChild(stream.wire.readNext(id, { offset }));
            yield* TestClock.adjust("1 second");
            // The trim follows the append before the reader can read it.
            yield* stream.append([{ n: 4 }, { n: 5 }]);
            yield* stream.trim({ through: offsetAt(4) });
            // Storage without push polls for a change.
            yield* TestClock.adjust("5 seconds");
            const result = yield* Fiber.join(waiting);
            expect(numbers(result.messages).at(-1)).toBe(5);
            expect(result.nextOffset).toBe(offsetAt(5));

            const idle = yield* stream
              .trim({ through: offsetAt(5) })
              .pipe(Effect.andThen(Effect.forkChild(stream.wire.readNext(id, { offset }))));

            yield* TestClock.adjust("5 minutes");
            expect(yield* Fiber.join(idle)).toMatchObject({
              messages: [],
              timedOut: true,
              nextOffset: offsetAt(5),
            });
            yield* stream.remove();
          }
        }),
      );

      it.effect("a follower whose cursor falls below the trim point fails with OffsetGone", () =>
        Effect.gen(function* () {
          const stream = yield* start("follow", 3);
          yield* stream.trim({ through: offsetAt(2) });
          const follow = stream.follow({ offset: offsetAt(1) }).pipe(Stream.runCollect);
          expect(yield* refusal(follow)).toBe("OffsetGone");
        }),
      );

      it.effect("a trim between the record read and the message read leaves no gap", () =>
        Effect.gen(function* () {
          const stream = yield* start("race", 6);
          const id = idOf("race");
          const trim = (sequence: number) => stream.trim({ through: offsetAt(sequence) });

          const below = yield* over(beforeMessages(trim(2)));
          expect(yield* Effect.flip(below.reader.read(id, { offset: offsetAt(1) }))).toMatchObject({
            _tag: "OffsetGone",
            earliest: offsetAt(1, 1),
          });

          const atPoint = yield* over(beforeMessages(trim(3)));
          expect(
            numbers((yield* atPoint.reader.read(id, { offset: offsetAt(3) })).messages),
          ).toEqual([4, 5, 6]);

          const fromStart = yield* over(beforeMessages(trim(4)));
          expect(numbers((yield* fromStart.reader.read(id)).messages)).toEqual([5, 6]);

          const next = yield* over(beforeMessages(trim(5)));
          expect(yield* refusal(next.reader.readNext(id, { offset: offsetAt(4) }))).toBe(
            "OffsetGone",
          );
        }),
      );

      it.effect("a trim and then a State compact between the two reads of the record", () =>
        Effect.gen(function* () {
          const stream = (yield* Rows).at({ id: "both" });
          const { id } = Rows.address({ id: "both" });
          yield* stream.create();
          yield* stream.append(
            DurableState.changes(
              Rows.address({ id: "both" }),
              Array.map([1, 2, 3, 4, 5] as const, (n) =>
                DurableState.upsert("row", { id: String(n), n }),
              ),
            ),
          );

          // The trim sets a trim point and the compact moves it on, so the record differs.
          const both = stream.wire
            .trim(id, { through: offsetAt(2) })
            .pipe(Effect.andThen(stream.compact({ through: offsetAt(4) })));

          const reading = yield* over(beforeMessages(both));
          expect(
            yield* Effect.flip(reading.reader.read(id, { offset: offsetAt(1) })),
          ).toMatchObject({ _tag: "OffsetGone", earliest: offsetAt(3, 1) });
        }),
      );

      it.effect("a delete, or a delete and create, between the two reads of the record", () =>
        Effect.gen(function* () {
          const stream = yield* start("again", 3);
          const id = idOf("again");
          const gone = yield* over(beforeMessages(stream.remove()));
          expect(yield* refusal(gone.reader.read(id, { offset: offsetAt(1) }))).toBe(
            "StreamNotFound",
          );

          yield* start("again", 3);

          // The new stream has one message, and it is trimmed. The old cursor is past its tail.
          const again = yield* over(
            beforeMessages(
              Effect.gen(function* () {
                yield* stream.remove();
                yield* TestClock.adjust("1 second");
                yield* stream.create();
                yield* stream.append([{ n: 10 }]);
                yield* stream.trim({ through: offsetAt(1) });
              }),
            ),
          );

          expect(yield* again.reader.read(id)).toMatchObject({
            messages: [],
            nextOffset: offsetAt(1),
          });
        }),
      );

      it.effect("a plan that met another replace runs again, and gives up after five", () =>
        Effect.gen(function* () {
          const stream = yield* start("retry", 20);
          const id = idOf("retry");
          const seen: Array<ReadonlyArray<number>> = [];

          const sum = (through: Offset, meanwhile: (run: number) => Effect.Effect<unknown>) =>
            stream.compact({
              through,
              replace: (messages) =>
                Stream.fromEffect(
                  Effect.gen(function* () {
                    const all = yield* Stream.runCollect(messages);
                    seen.push(Array.map(all, ({ item }) => item.n));
                    yield* meanwhile(seen.length);

                    return {
                      item: { n: Array.reduce(all, 0, (total, { item }) => total + item.n) },
                    };
                  }),
                ),
            });

          // The other compact replaces the one message at 1 with one message at 1. The oldest
          // offset is the same before and after it, so only the trim point shows it.
          const replaceFirst = stream
            .compact({ through: offsetAt(1), replace: () => Stream.make({ item: { n: 100 } }) })
            .pipe(Effect.orDie);

          yield* sum(offsetAt(3), (run) => (run === 1 ? replaceFirst : Effect.void));
          expect(seen).toEqual([
            [1, 2, 3],
            [100, 2, 3],
          ]);
          expect((yield* stored(id))[0]).toEqual([offsetAt(3), `{"n":105}`]);

          // A trim past `through` leaves nothing to do, and no later run commits.
          seen.length = 0;
          expect(
            yield* sum(offsetAt(4), () => Effect.orDie(stream.trim({ through: offsetAt(5) }))),
          ).toEqual({ removed: 0 });
          expect(seen).toHaveLength(1);

          seen.length = 0;

          const busy = sum(offsetAt(20), (run) =>
            Effect.orDie(stream.trim({ through: offsetAt(5 + run) })),
          );

          expect(yield* refusal(busy)).toBe("StreamBusy");
          expect(seen).toHaveLength(5);
          expect(yield* stored(id)).toHaveLength(10);
        }),
      );

      it.effect("an append during the plan commits first and stays", () =>
        Effect.gen(function* () {
          const stream = yield* start("append", 3);
          yield* stream.compact({
            through: offsetAt(3),
            replace: (messages) =>
              Stream.unwrap(Effect.as(Effect.orDie(stream.append([{ n: 4 }])), messages)),
          });
          expect(Array.map(yield* stored(idOf("append")), ([offset]) => offset)).toEqual([
            offsetAt(2, 1),
            offsetAt(2, 2),
            offsetAt(3),
            offsetAt(4),
          ]);
        }),
      );

      it.effect("a stream deleted and created during the plan is not touched", () =>
        Effect.gen(function* () {
          const stream = yield* start("recreated", 3);
          let runs = 0;
          yield* stream.compact({
            through: offsetAt(2),
            replace: (messages) =>
              Stream.unwrap(
                Effect.gen(function* () {
                  runs++;

                  if (runs === 1) {
                    yield* stream.remove();
                    yield* TestClock.adjust("1 second");
                    yield* start("recreated", 4);
                  }

                  return Stream.filter(messages, ({ item }) => item.n === 2);
                }).pipe(Effect.orDie),
              ),
          });
          expect(runs).toBe(2);
          expect(yield* stored(idOf("recreated"))).toHaveLength(3);
        }),
      );

      it.effect("refuses a fork, and a fork of a trimmed or custom compacted stream", () =>
        Effect.gen(function* () {
          const facts = yield* Facts;
          const source = yield* start("source", 3);
          yield* facts.at({ id: "child" }).fork({ id: "source" });
          expect(yield* refusal(facts.at({ id: "child" }).trim({ through: offsetAt(1) }))).toBe(
            "InvalidTrimRequest",
          );

          // Copy storage gives a fork its own messages, so the source has no live fork there.
          if (!constrained)
            expect(yield* refusal(source.trim({ through: offsetAt(1) }))).toBe(
              "InvalidTrimRequest",
            );
          yield* facts.at({ id: "child" }).remove();

          const summary = yield* start("summary", 3);
          yield* summary.compact({
            through: offsetAt(2),
            replace: () => Stream.make({ item: { n: 3 } }),
          });
          const bare = yield* start("all-gone", 3);
          yield* bare.trim({ through: offsetAt(3) });
          yield* source.trim({ through: offsetAt(1) });

          for (const id of ["source", "summary", "all-gone"])
            for (const forkOffset of ["-1", undefined, offsetAt(1), offsetAt(3)] as const)
              expect(
                yield* refusal(
                  facts
                    .at({ id: "late" })
                    .fork({ id }, forkOffset === undefined ? {} : { forkOffset }),
                ),
              ).toBe("CreateConflict");
          expect(yield* refusal(facts.at({ id: "late" }).head())).toBe("StreamNotFound");
        }),
      );

      it.effect("a trim that commits while a fork is planned refuses the fork", () =>
        Effect.gen(function* () {
          const facts = yield* Facts;
          const source = yield* start("fork-race", 3);
          let pending = true;

          const { writer } = yield* over((storage) => ({
            mutate: (batch) =>
              Effect.suspend(() => {
                if (!pending || constrained) return Effect.void;
                pending = false;

                return Effect.orDie(source.trim({ through: offsetAt(1) }));
              }).pipe(Effect.andThen(storage.mutate(batch))),
            messages: (id, window) =>
              storage.messages(id, window).pipe(
                Effect.tap(() => {
                  // Copy storage reads the prefix first, and then checks the source record.
                  if (!pending || !constrained || window.until === undefined) return Effect.void;
                  pending = false;

                  return Effect.orDie(source.trim({ through: offsetAt(1) }));
                }),
              ),
          }));

          expect(
            yield* refusal(writer.create(idOf("fork-late"), { forkedFrom: idOf("fork-race") })),
          ).toBe("CreateConflict");
          expect(pending).toBe(false);
          expect(yield* refusal(facts.at({ id: "fork-late" }).head())).toBe("StreamNotFound");
        }),
      );

      it.effect(
        "`Writer.trim` takes a State stream, and a later compact moves its trim point",
        () =>
          Effect.gen(function* () {
            const stream = (yield* Rows).at({ id: "a" });
            const { id } = Rows.address({ id: "a" });
            yield* stream.create();
            yield* stream.append(
              DurableState.changes(
                Rows.address({ id: "a" }),
                Array.map([1, 2, 3, 4] as const, (n) =>
                  DurableState.upsert("row", { id: String(n), n }),
                ),
              ),
            );
            expect(yield* stream.wire.trim(id, { through: offsetAt(2) })).toEqual({ removed: 2 });
            expect(yield* refusal(stream.wire.read(id, { offset: offsetAt(1) }))).toBe(
              "OffsetGone",
            );
            yield* stream.compact({ through: offsetAt(3) });
            expect((yield* recordOf(id)).horizon).toBe(offsetAt(2, 1));
            expect(yield* refusal(stream.wire.read(id, { offset: offsetAt(1) }))).toBe(
              "OffsetGone",
            );
            // `reset`, `snapshot-start`, row 3, `snapshot-end` and message 4.
            expect((yield* stream.wire.read(id)).messages).toHaveLength(5);
          }),
      );
    },
  );

interface Reader {
  cursor: Offset | "-1";
  total: number;
  seen: Array<number>;
}

const fresh = (): Reader => ({ cursor: "-1", total: 0, seen: [] });

/** A pseudo random number below `n`, the same on each run. */
const random = (seed: number) => {
  let state = seed;

  return (n: number) => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;

    return Math.floor((state / 2 ** 32) * n);
  };
};

layer(MemoryStorage.layer(group, { readLimit: 3 }))((it) => {
  it.effect("a reader that restarts on OffsetGone ends with what a full read gives", () =>
    Effect.gen(function* () {
      const next = random(11);
      const counts = { restarts: 0, insideHead: 0, reads: 0 };

      for (let round = 0; round < 150; round++) {
        const kind = (["trim", "summary", "filter"] as const)[next(3)] ?? "trim";
        const name = `model-${round}`;
        const stream = yield* start(name, 0);
        const readers: Array<Reader> = [];
        let size = 0;

        /** Read one page. Returns whether the reader is at the tail. */
        const page = (reader: Reader) =>
          stream.wire.read(idOf(name), { offset: reader.cursor }).pipe(
            Effect.map((result) => {
              counts.reads++;

              for (const n of numbers(result.messages)) {
                reader.total += n;
                reader.seen.push(n);
              }

              reader.cursor = result.nextOffset;

              if (!reader.cursor.endsWith("_0000000000000000")) counts.insideHead++;

              return result.upToDate;
            }),
            Effect.catchTag("OffsetGone", () =>
              Effect.sync(() => {
                Object.assign(reader, fresh());
                counts.restarts++;

                return false;
              }),
            ),
          );

        for (let step = 0; step < 5; step++) {
          const from = size + 1;
          const added = next(12) + 1;
          yield* stream.append(Array.makeBy(added, (index) => ({ n: from + index })));
          size += added;
          readers.push(fresh());

          for (const reader of readers) for (let k = next(4); k > 0; k--) yield* page(reader);
          const through = offsetAt(from + next(added));

          if (kind === "trim") yield* stream.trim({ through });

          if (kind === "summary")
            yield* stream.compact({
              through,
              replace: (messages) =>
                Stream.fromEffect(
                  Stream.runFold(
                    messages,
                    () => 0,
                    (sum, { item }) => sum + item.n,
                  ).pipe(Effect.map((n) => ({ item: { n } }))),
                ),
            });

          if (kind === "filter")
            yield* stream.compact({
              through,
              replace: Stream.filter(({ item }) => item.n % 2 === 0),
            });

          for (const reader of readers) if (next(2) === 1) yield* page(reader);
        }

        const full = fresh();

        while (!(yield* page(full)));

        if (kind === "summary") expect(full.total).toBe((size * (size + 1)) / 2);

        for (const reader of readers) {
          while (!(yield* page(reader)));

          if (kind === "summary") expect(reader.total).toBe(full.total);
          else {
            // Each number at most once, and every number that is still stored.
            expect(new Set(reader.seen).size).toBe(reader.seen.length);
            expect(Array.difference(full.seen, reader.seen)).toEqual([]);
          }
        }
      }

      // The run met each case that the rule is about.
      expect(counts.restarts).toBeGreaterThan(50);
      expect(counts.insideHead).toBeGreaterThan(50);
    }),
  );

  it.effect("a trim that commits in a page of a long `replace` input does not give a part", () =>
    Effect.gen(function* () {
      const stream = yield* start("paged", 2_500);
      const id = idOf("paged");
      const entered = yield* Deferred.make<void>();

      const { writer } = yield* over(
        beforeMessages(
          Effect.andThen(
            Deferred.succeed(entered, undefined),
            stream.trim({ through: offsetAt(1_500) }),
          ),
          ({ after, limit }) => limit === 1_000 && after !== undefined,
        ),
      );

      const runs: Array<number> = [];

      yield* writer.replace(id, {
        through: offsetAt(2_000),
        replace: (messages) =>
          Stream.unwrap(
            Effect.map(Stream.runCollect(messages), (all) => {
              runs.push(all.length);

              return Stream.empty;
            }),
          ),
      });
      expect(yield* Deferred.isDone(entered)).toBe(true);
      expect(runs.at(-1)).toBe(500);
      expect(runs).toHaveLength(2);
      expect(yield* stored(id)).toHaveLength(500);
    }),
  );
});
