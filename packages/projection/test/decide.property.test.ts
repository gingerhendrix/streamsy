/* oxlint-disable effecttsgo/strict-effect-provide -- Each generated case starts its own storage, so that the cases are independent. */
import { expect, it } from "@effect/vitest";
import { Arbitrary, Array, Effect, Exit, Layer, Option, Record, Schedule, Schema } from "effect";
import { MemoryStorage, OffsetMismatch, Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, type Snapshot } from "@streamsy/projection";

/** A fixed seed keeps CI repeatable. */
const checks = { seed: "streamsy-decide", runs: 80, size: 30, maxShrinks: 300 };

class Left extends Streamsy.json<Left>()("DecideProperty/Left", "decide-property/left", {
  schema: Schema.Finite,
}) {}

class Right extends Streamsy.json<Right>()("DecideProperty/Right", "decide-property/right", {
  schema: Schema.Finite,
}) {}

// Two messages to a page, so that a fold of a long tail reads several pages.
const host = Layer.merge(
  Protocol.bind(MemoryStorage.layerProtocol({ readLimit: 2 }), Streamsy.group(Left, Right)),
  CheckpointStore.layerMemory,
);

const Lists = Schema.Struct({
  left: Schema.Array(Schema.Finite),
  right: Schema.Array(Schema.Finite),
});

type Lists = typeof Lists.Type;

// The state is each input's items in order, so a lost, repeated or reordered item shows in it.
const lists = Projection.fold({
  id: "decide-property-lists",
  inputs: { left: Left, right: Right },
  state: { schema: Lists, initial: { left: [], right: [] } },
  fold: (state, { input, item }) => ({ ...state, [input]: [...state[input], item] }),
}).singleton;

const int = (maximum: number) =>
  Arbitrary.schema(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum })));

const sides = Arbitrary.schema(Schema.Literals(["left", "right"]));

const count = Arbitrary.map(int(2), (n) => n + 1);

const appends = Arbitrary.array(Arbitrary.all({ input: sides, count }), { maxLength: 3 });

/** A rival append to the input of the decision (`own`) or to the other input. */
const rivals = Arbitrary.array(
  Arbitrary.all({ own: Arbitrary.map(int(2), (n) => n === 0), count }),
  {
    minLength: 1,
    maxLength: 3,
  },
);

interface Append {
  readonly input: "left" | "right";
  readonly count: number;
}

const inputs = {
  scenario: Arbitrary.all({
    /** What a saved checkpoint already holds. */
    saved: appends,
    /** What the streams hold past the checkpoint. */
    tail: appends,
    /** What others append during each decision, after its snapshot. */
    rivals: Arbitrary.array(rivals, { maxLength: 6 }),
    input: sides,
    /** How many items the decision appends. Few decisions append nothing. */
    items: Arbitrary.map(int(5), (n) => (n === 3 ? 0 : 1 + (n % 2))),
    retries: Arbitrary.map(int(5), (n) => Math.min(n, 4)),
  }),
};

type Scenario = typeof inputs.scenario extends Arbitrary.Arbitrary<infer A> ? A : never;

/** The decisions that a call makes: each lost race costs one retry. */
const outcomeOf = ({ rivals: all, items, retries }: Scenario) => {
  if (items === 0) return { decisions: 1, result: "unchanged" as const };

  const races = (attempt: number) => Array.some(all[attempt] ?? [], (rival) => rival.own);
  let lost = 0;

  while (races(lost)) {
    lost += 1;

    if (lost > retries) return { decisions: lost, result: "lost" as const };
  }

  return { decisions: lost + 1, result: "appended" as const };
};

it.effect.prop(
  "decide sees the items before its append and no others, and appends once",
  inputs,
  ({ scenario }) =>
    Effect.gen(function* () {
      const streams = { left: (yield* Left).singleton, right: (yield* Right).singleton };
      const log = { left: Array.empty<number>(), right: Array.empty<number>() };
      let last = 0;

      /** Append items that no other append holds, and record them. */
      const write = Effect.fnUntraced(function* (append: Append) {
        const items = Array.makeBy(append.count, () => (last += 1));
        yield* streams[append.input].append(items);
        log[append.input].push(...items);
      });

      yield* streams.left.create();
      yield* streams.right.create();
      yield* Effect.forEach(scenario.saved, write);
      yield* Projection.run(lists);
      const checkpoint = yield* Projection.saved(lists);
      yield* Effect.forEach(scenario.tail, write);

      // Each decision has its own items, so the items of a lost decision show in the stream.
      const itemsOf = (decision: number) =>
        [-10 * decision - 1, -10 * decision - 2].slice(0, scenario.items);

      // What each decision saw, and what the streams held at that time.
      const seen: Array<Snapshot<Lists, (typeof lists)["inputs"]>> = [];
      const present: typeof seen = [];
      let decisions = 0;

      const exit = yield* Projection.decide(lists, {
        input: scenario.input,
        retry: Schedule.recurs(scenario.retries),
        decide: ({ state, offsets }) =>
          Effect.gen(function* () {
            seen.push({ state, offsets });
            present.push({
              state: { left: [...log.left], right: [...log.right] },
              offsets: {
                left: (yield* streams.left.head()).offset,
                right: (yield* streams.right.head()).offset,
              },
            });

            const other = scenario.input === "left" ? "right" : "left";

            const before = Array.map(scenario.rivals[decisions] ?? [], (rival) => ({
              input: rival.own ? scenario.input : other,
              count: rival.count,
            }));

            decisions += 1;
            yield* Effect.forEach(before, write);

            return { value: decisions, items: itemsOf(decisions) };
          }),
      }).pipe(Effect.exit);

      expect(seen).toEqual(present);

      const expected = outcomeOf(scenario);
      expect(decisions).toBe(expected.decisions);

      if (expected.result === "lost") {
        const error = Option.getOrUndefined(Exit.findErrorOption(exit));
        expect(error).toBeInstanceOf(OffsetMismatch);
      } else {
        if (expected.result === "appended") log[scenario.input].push(...itemsOf(decisions));

        const answer = Exit.isSuccess(exit) ? exit.value : undefined;
        expect(answer?.value).toBe(decisions);
        expect(answer?.appended).toBe(expected.result === "appended");

        if (expected.result === "appended")
          expect(answer?.offset).toBe((yield* streams[scenario.input].head()).offset);
      }

      expect((yield* streams.left.collect()).items).toEqual(log.left);
      expect((yield* streams.right.collect()).items).toEqual(log.right);
      // A decision folds in memory only.
      expect(yield* Projection.saved(lists)).toEqual(checkpoint);
    }).pipe(Effect.provide(host, { local: true })),
  { arbitrary: checks },
);

it.effect("the generated scenarios reach each case", () =>
  Effect.gen(function* () {
    const seen = {
      "append at the first decision": 0,
      "append after one lost race": 0,
      "append after two or more lost races": 0,
      "retries that run out": 0,
      "decision with no items": 0,
      "rival on the other input only": 0,
      "checkpoint with a tail": 0,
      "tail of several pages": 0,
      "two appended items": 0,
    };

    const result = yield* Arbitrary.checkEffect(
      Arbitrary.all(inputs),
      ({ scenario }) => {
        const { decisions, result: ended } = outcomeOf(scenario);

        if (ended === "unchanged") seen["decision with no items"] += 1;
        else if (ended === "lost") seen["retries that run out"] += 1;
        else if (decisions === 1) seen["append at the first decision"] += 1;
        else if (decisions === 2) seen["append after one lost race"] += 1;
        else seen["append after two or more lost races"] += 1;

        if (ended === "appended" && scenario.items === 2) seen["two appended items"] += 1;

        if (scenario.saved.length > 0 && scenario.tail.length > 0)
          seen["checkpoint with a tail"] += 1;

        if (Array.some(scenario.tail, (batch) => batch.count > 2))
          seen["tail of several pages"] += 1;

        const [first] = scenario.rivals;

        if (first !== undefined && !Array.some(first, (rival) => rival.own))
          seen["rival on the other input only"] += 1;

        return true;
      },
      checks,
    );

    expect(result._tag).toBe("Passed");
    expect(Record.filter(seen, (times) => times < 3)).toEqual({});
  }),
);
