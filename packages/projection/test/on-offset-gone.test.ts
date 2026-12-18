/** `onOffsetGone`: what a projection does when a trim passed the cursor of an input. */
import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Exit, Layer, Option, Schema, Scope } from "effect";
import { type Offset, StorageOwner, Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  Projection,
  type ProjectionFault,
  type Slice,
} from "@streamsy/projection";
import { eventually } from "./support/eventually.ts";
import { memoryHost } from "./support/memory-host.ts";

class Facts extends Streamsy.json<Facts>()("OffsetGone/Facts", "facts/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Other extends Streamsy.json<Other>()("OffsetGone/Other", "other/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

const group = Streamsy.group(Facts, Other);

const host = () => {
  const local = memoryHost({ readLimit: 4 });

  return Projection.Registry.layer.pipe(
    Layer.provideMerge(Protocol.bind(local, group).pipe(Layer.provideMerge(local))),
  );
};

/** Append `numbers`, one message each, and return the last offset. */
const write = (id: string, ...numbers: Array.NonEmptyReadonlyArray<number>) =>
  Effect.flatMap(Facts, (facts) =>
    Effect.map(facts.at({ id }).append(numbers), ({ offset }) => offset),
  );

const seed = (id: string) =>
  Effect.gen(function* () {
    const stream = (yield* Facts).at({ id });
    yield* stream.create();
    yield* write(id, 1, 2, 3);

    return stream;
  });

const inputsOf = (id: string) => ({ facts: Facts.address({ id }) });

type Seen = Pick<Slice<number>, "from" | "items" | "nextOffset" | "upToDate">;

const seenOf = ({ from, items, nextOffset, upToDate }: Slice<number>): Seen => ({
  from,
  items,
  nextOffset,
  upToDate,
});

const crash = "crash" as const;

/** A projection that records each slice, and fails while `failing` is true. */
const recording = (id: string, policy?: "fail" | "restart", transaction = false) => {
  const seen: Array<Seen> = [];
  const units: Array<string> = [];
  const control = { failing: false };

  const definition = {
    id: `recording-${id}`,
    inputs: inputsOf(id),
    onOffsetGone: policy === undefined ? undefined : { facts: policy },
    process: (
      batch: { readonly facts: Slice<number> },
      unit: { readonly idempotencyKey: string },
    ) =>
      Effect.suspend(() => {
        seen.push(seenOf(batch.facts));
        units.push(unit.idempotencyKey);

        return control.failing ? Effect.fail(crash) : Effect.void;
      }),
  };

  return {
    seen,
    units,
    control,
    run: Effect.suspend(
      (): Effect.Effect<
        {
          readonly status: string;
          readonly units: number;
          readonly items: number;
          readonly offsets: { readonly facts?: Offset | "-1" };
        },
        typeof crash | ProjectionFault,
        Facts | CheckpointStore | StorageOwner
      > =>
        transaction
          ? Projection.run(Projection.process({ ...definition, transaction: true }).singleton)
          : Projection.run(Projection.process(definition).singleton),
    ),
  };
};

const fold = (id: string, policy: "fail" | "restart") =>
  Projection.fold({
    id: `fold-${id}`,
    inputs: inputsOf(id),
    onOffsetGone: { facts: policy },
    state: { schema: Schema.Array(Schema.String), initial: [] },
    fold: (state, { item }, unit) => [...state, `${item}${unit.ranges.facts?.from === "-1"}`],
  }).singleton;

const define = (onOffsetGone: Record<string, string>) =>
  Projection.process({
    id: "checked",
    inputs: inputsOf("checked"),
    // SAFETY: not safe. The compiler refuses these values, and this test is for JavaScript.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: see above.
    onOffsetGone: onOffsetGone,
    process: () => Effect.void,
  });

const savedOffset = (id: string) =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;

    const { record } = yield* store.load({
      id: `recording-${id}`,
      generation: 1,
      params: {},
    });

    return Option.getOrThrow(record).inputs.facts;
  });

layer(host())((it) => {
  for (const policy of [undefined, "fail"] as const)
    it.effect(`${policy ?? "no option"}: the binding stops and keeps its checkpoint`, () =>
      Effect.gen(function* () {
        const id = `fail-${policy}`;
        const stream = yield* seed(id);
        const projection = recording(id, policy);
        const { offsets } = yield* projection.run;
        yield* stream.trim({ through: yield* write(id, 4, 5) });
        yield* write(id, 6);

        for (let run = 0; run < 2; run++)
          expect(yield* Effect.flip(projection.run)).toMatchObject({
            _tag: "ProjectionFault",
            isRetryable: false,
            reason: { _tag: "HistoryUnavailable", cause: { _tag: "OffsetGone" } },
          });
        expect(yield* savedOffset(id)).toBe(offsets.facts);
        expect(projection.seen).toHaveLength(1);
      }),
    );

  for (const transaction of [false, true])
    it.effect(`restart, transaction ${transaction}: the handler gets what is left`, () =>
      Effect.gen(function* () {
        const id = `left-${transaction}`;
        const stream = yield* seed(id);
        const projection = recording(id, "restart", transaction);
        yield* projection.run;
        yield* stream.trim({ through: yield* write(id, 4, 5) });
        const tail = yield* write(id, 6, 7);

        expect(yield* projection.run).toMatchObject({ status: "caught-up", units: 1, items: 2 });
        expect(projection.seen.slice(1)).toEqual([
          { from: "-1", items: [6, 7], nextOffset: tail, upToDate: true },
        ]);
        expect(yield* savedOffset(id)).toBe(tail);

        // The next unit goes on from there.
        yield* write(id, 8);
        yield* projection.run;
        expect(projection.seen.at(-1)).toMatchObject({ from: tail, items: [8] });
        expect(new Set(projection.units).size).toBe(3);
      }),
    );

  for (const transaction of [false, true])
    it.effect(`restart, transaction ${transaction}: with no message left it is one unit`, () =>
      Effect.gen(function* () {
        const id = `none-${transaction}`;
        const stream = yield* seed(id);
        const projection = recording(id, "restart", transaction);
        yield* projection.run;
        const tail = yield* write(id, 4, 5);
        yield* stream.trim({ through: tail });

        expect(yield* projection.run).toMatchObject({ status: "caught-up", units: 1, items: 0 });
        expect(projection.seen.slice(1)).toEqual([
          { from: "-1", items: [], nextOffset: tail, upToDate: true },
        ]);
        expect(yield* savedOffset(id)).toBe(tail);
        // Nothing more to do, and the next message is an ordinary unit.
        expect(yield* projection.run).toMatchObject({ units: 0 });
        yield* write(id, 6);
        yield* projection.run;
        expect(projection.seen.at(-1)).toMatchObject({ from: tail, items: [6] });
      }),
    );

  it.effect("a restart that crashed is retried as the same unit, with and without messages", () =>
    Effect.gen(function* () {
      for (const left of [true, false]) {
        const id = `crash-${left}`;
        const stream = yield* seed(id);
        const projection = recording(id, "restart");
        yield* projection.run;
        yield* stream.trim({ through: yield* write(id, 4, 5) });

        if (left) yield* write(id, 6);
        projection.control.failing = true;
        expect(yield* Effect.flip(projection.run)).toBe(crash);
        projection.control.failing = false;
        // More messages arrive before the retry. They are not in the pinned unit.
        yield* write(id, 9);
        yield* projection.run;
        expect(projection.seen).toHaveLength(4);
        expect(projection.seen[2]).toEqual(projection.seen[1]);
        expect(projection.seen[1]).toMatchObject({ from: "-1", items: left ? [6] : [] });
        expect(projection.units[2]).toBe(projection.units[1]);
        expect(projection.seen[3]).toMatchObject({ items: [9] });
      }
    }),
  );

  it.effect("a runner that starts again after the trim restarts the input, and follows on", () =>
    Effect.gen(function* () {
      for (const left of [true, false]) {
        const id = `attach-${left}`;
        const stream = yield* seed(id);
        const seen: Array<Seen> = [];

        const projection = Projection.process({
          id: `attached-${left}`,
          inputs: inputsOf(id),
          onOffsetGone: { facts: "restart" },
          process: (batch) => Effect.sync(() => void seen.push(seenOf(batch.facts))),
        });

        const attached = (durable: boolean) =>
          Effect.gen(function* () {
            const scope = yield* Scope.fork(yield* Scope.Scope);
            yield* Layer.build(Projection.attach(projection, { durable })).pipe(
              Scope.provide(scope),
            );

            return scope;
          });

        const units = (count: number) =>
          eventually(
            Effect.sync(() => seen.length),
            (length) => length === count,
          );

        const first = yield* attached(false);
        expect(yield* units(1)).toBe(1);
        yield* Scope.close(first, Exit.void);

        // The trim passes the cursor while no runner is there.
        yield* stream.trim({ through: yield* write(id, 4, 5) });
        yield* attached(false);

        // An attached runner with a checkpoint waits for the next commit to its input.
        const tail = yield* (yield* StorageOwner).withTransaction(
          Effect.gen(function* () {
            const offset = yield* write(id, 6);

            if (!left) yield* stream.trim({ through: offset });

            return offset;
          }),
        );

        expect(yield* units(2)).toBe(2);
        expect(seen[1]).toEqual({
          from: "-1",
          items: left ? [6] : [],
          nextOffset: tail,
          upToDate: true,
        });
        yield* write(id, 7);
        expect(yield* units(3)).toBe(3);
        expect(seen[2]).toMatchObject({ from: tail, items: [7] });
      }
    }),
  );

  it.effect("only the input that a trim passed starts again", () =>
    Effect.gen(function* () {
      const stream = yield* seed("two");
      const other = (yield* Other).at({ id: "two" });
      yield* other.create();
      yield* other.append([10]);
      const seen: Array<readonly [Seen, Seen]> = [];

      const projection = Projection.process({
        id: "two-inputs",
        inputs: { facts: Facts.address({ id: "two" }), other: Other.address({ id: "two" }) },
        onOffsetGone: { facts: "restart" },
        process: (batch) =>
          Effect.sync(() => void seen.push([seenOf(batch.facts), seenOf(batch.other)])),
      }).singleton;

      const { offsets } = yield* Projection.run(projection);
      const through = yield* write("two", 4);
      yield* stream.trim({ through });
      const appended = yield* other.append([11]);
      yield* Projection.run(projection);
      expect(seen[1]).toEqual([
        { from: "-1", items: [], nextOffset: through, upToDate: true },
        { from: offsets.other, items: [11], nextOffset: appended.offset, upToDate: true },
      ]);

      // `other` has the default.
      yield* other.append([12]);
      yield* other.trim({ through: (yield* other.append([13])).offset });
      expect(yield* Effect.flip(Projection.run(projection))).toMatchObject({
        input: "other",
        reason: { _tag: "HistoryUnavailable" },
      });
    }),
  );

  it.effect("a fold keeps its state, and `current` gives what `run` saves", () =>
    Effect.gen(function* () {
      for (const left of [true, false]) {
        const id = `current-${left}`;
        const stream = yield* seed(id);
        yield* Projection.run(fold(id, "restart"));
        const through: Offset = yield* write(id, 4);
        yield* stream.trim({ through });

        if (left) yield* write(id, 5);
        const current = yield* Projection.current(fold(id, "restart"));
        expect(current.state).toEqual(["1true", "2true", "3true", ...(left ? ["5true"] : [])]);
        expect(yield* Effect.flip(Projection.current(fold(id, "fail")))).toMatchObject({
          reason: { _tag: "HistoryUnavailable" },
        });
        expect(yield* Projection.run(fold(id, "restart"))).toMatchObject(current);
      }
    }),
  );

  it.effect("a restart on a deleted stream ends the binding as any loss of its input does", () =>
    Effect.gen(function* () {
      const stream = yield* seed("deleted");
      const projection = recording("deleted", "restart");
      yield* projection.run;
      yield* stream.trim({ through: yield* write("deleted", 4) });
      yield* stream.remove();
      expect((yield* projection.run).status).toBe("source-closed");
    }),
  );

  it.effect("JavaScript callers get an error for an unknown input or value", () =>
    Effect.sync(() => {
      expect(() => define({ fact: "restart" })).toThrow(/fact, which is not an input/);
      expect(() => define({ facts: "skip" })).toThrow(/only "fail" or "restart"/);
    }),
  );
});
