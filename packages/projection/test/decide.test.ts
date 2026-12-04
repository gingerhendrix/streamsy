import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Layer, Effect, Schedule, Schema } from "effect";
import { Offset, OffsetMismatch, StreamId, Streamsy, MemoryStorage } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection } from "@streamsy/projection";

class Numbers extends Streamsy.json<Numbers>()("decide/Numbers", "decide/numbers", {
  schema: Schema.Finite,
}) {}

class Words extends Streamsy.json<Words>()("decide/Words", "decide/words", {
  schema: Schema.String,
}) {}

const host = Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Numbers, Words));

const Totals = Schema.Struct({ sum: Schema.Finite, words: Schema.Finite });

const totals = Projection.fold({
  id: "decide-totals",
  inputs: { numbers: Numbers, words: Words },
  state: { schema: Totals, initial: { sum: 0, words: 0 } },
  fold: (state, entry) =>
    entry.input === "numbers"
      ? { ...state, sum: state.sum + entry.item }
      : { ...state, words: state.words + 1 },
}).singleton;

const seed = Effect.gen(function* () {
  const numbers = (yield* Numbers).singleton;
  const words = (yield* Words).singleton;
  yield* numbers.create();
  yield* words.create();
  yield* numbers.append([2, 3]);
  yield* words.append(["a"]);
});

const tailOf = (
  stream: (typeof Numbers.Service)["singleton"] | (typeof Words.Service)["singleton"],
) => stream.head().pipe(Effect.map((head) => head.offset));

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect("decide appends to the named input with that input's offset", () =>
    Effect.gen(function* () {
      yield* seed;
      const numbers = (yield* Numbers).singleton;
      const words = (yield* Words).singleton;
      const expected: Array<string | undefined> = [];
      const wordsTail = yield* tailOf(words);
      const numbersTail = yield* tailOf(numbers);

      const decided = yield* Projection.decide(totals, {
        input: "words",
        decide: ({ state, offsets }) =>
          Effect.succeed({ value: offsets, items: [`sum ${state.sum}`] }),
      }).pipe(
        Effect.provideService(Words, {
          owner: words.owner,
          singleton: words,
          wire: {
            ...words.wire,
            append: (id, options) => {
              expected.push(options.expectedOffset);

              return words.wire.append(id, options);
            },
          },
        }),
      );

      expect(decided.value).toEqual({ numbers: numbersTail, words: wordsTail });
      expect(expected).toEqual([wordsTail]);
      expect(decided.appended).toBe(true);
      expect(decided.offset).toBe(yield* tailOf(words));
      expect((yield* words.collect()).items).toEqual(["a", "sum 5"]);
      expect(yield* tailOf(numbers)).toBe(numbersTail);
    }),
  );
});

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect("decide with no items does not append", () =>
    Effect.gen(function* () {
      yield* seed;
      const words = (yield* Words).singleton;
      const tail = yield* tailOf(words);

      const decided = yield* Projection.decide(totals, {
        input: "words",
        decide: ({ state }) => Effect.succeed({ value: state, items: [] }),
      });

      expect(decided).toEqual({ value: { sum: 5, words: 1 }, offset: tail, appended: false });
      expect(yield* tailOf(words)).toBe(tail);
    }),
  );
});

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect("decide folds and decides again after a lost race", () =>
    Effect.gen(function* () {
      yield* seed;
      const numbers = (yield* Numbers).singleton;
      const seen: Array<number> = [];

      const decided = yield* Projection.decide(totals, {
        input: "numbers",
        decide: ({ state }) =>
          Effect.gen(function* () {
            seen.push(state.sum);

            // The first decision loses to a rival write.
            if (seen.length === 1) yield* numbers.append([10]);

            return { value: state.sum, items: [-state.sum] };
          }),
      });

      expect(seen).toEqual([5, 15]);
      expect(decided.value).toBe(15);
      expect((yield* numbers.collect()).items).toEqual([2, 3, 10, -15]);
      expect((yield* Projection.current(totals)).state.sum).toBe(0);
      expect((yield* Projection.saved(totals)).state.sum).toBe(0);
    }),
  );
});

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect("decide fails with the last OffsetMismatch when the schedule ends", () =>
    Effect.gen(function* () {
      yield* seed;
      const numbers = (yield* Numbers).singleton;
      let decisions = 0;

      const failure = yield* Effect.flip(
        Projection.decide(totals, {
          input: "numbers",
          decide: () =>
            Effect.gen(function* () {
              decisions += 1;
              yield* numbers.append([1]);

              return { value: undefined, items: [0] };
            }),
          retry: Schedule.recurs(1),
        }),
      );

      expect(decisions).toBe(2);
      expect(failure).toBeInstanceOf(OffsetMismatch);
    }),
  );
});

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect("decide does not retry an OffsetMismatch that its own decide raises", () =>
    Effect.gen(function* () {
      yield* seed;
      const numbers = (yield* Numbers).singleton;
      const tail = yield* tailOf(numbers);

      const own = new OffsetMismatch({
        id: StreamId.make("elsewhere"),
        expected: Offset.make("a"),
        actual: Offset.make("b"),
      });

      let decisions = 0;

      const failure = yield* Effect.flip(
        Projection.decide(totals, {
          input: "numbers",
          decide: () => {
            decisions += 1;

            return Effect.fail(own);
          },
        }),
      );

      expect(failure).toBe(own);
      expect(decisions).toBe(1);
      expect(yield* tailOf(numbers)).toBe(tail);
    }),
  );
});
