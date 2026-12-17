/** A pinned unit whose input a compact changed. Its retry must not read other messages. */
import { layer } from "@effect/vitest";
import { Array, Effect, Layer, Option, Schema } from "effect";
import { expect } from "vitest";
import { DurableState, MemoryStorage, type Offset, StorageFault, Streamsy } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, ProjectionFault, type Unit } from "@streamsy/projection";
import type { CheckpointRecord } from "@streamsy/projection/checkpoint";
import { Workspace } from "./support/compact.ts";
import { withFamilies } from "./support/families.ts";

class Out extends Streamsy.json<Out>()("CompactPinned/Out", "out/:name", {
  params: { name: Schema.String },
  schema: Schema.String,
}) {}

/** A host with `readLimit` messages in a page. */
const host = (readLimit?: number) => {
  const storage = MemoryStorage.layerProtocol(readLimit === undefined ? {} : { readLimit });

  return Layer.merge(storage, CheckpointStore.layer.pipe(Layer.provide(storage)));
};

const lost = new StorageFault({ operation: "append", message: "lost", isRetryable: true });

/** A State stream, a projection that describes each batch, and a run whose append is lost. */
const scenario = Effect.fn("Test.scenario")(function* (name: string) {
  const input = Workspace.address({ id: name });
  const output = Out.address({ name });
  const stream = (yield* Workspace).at({ id: name });
  const out = yield* Out;
  const store = yield* CheckpointStore;
  const units: Array<Unit> = [];
  yield* stream.create();
  yield* Streams.create(output);

  const projection = Projection.mapAccumBatch({
    id: `described-${name}`,
    params: {},
    generation: 1,
    inputs: { input },
    outputs: { output },
    state: { schema: Schema.Null, initial: null },
    mapAccumBatch: (_state, batch, unit) =>
      Effect.sync(() => {
        units.push(unit);

        const items = Array.map(batch.input.items, (item) =>
          DurableState.isControl(item) ? item.headers.control : `${item.type}/${item.key}`,
        );

        return [null, { output: [Array.join(items, " ")] }] as const;
      }),
  }).singleton;

  const key = Projection.key(projection);

  return {
    stream,
    units,
    /** Write the rows `keys` in turn, one message each. */
    write: (keys: ReadonlyArray<string>) =>
      Effect.forEach(keys, (id, count) =>
        Effect.map(
          stream.append(DurableState.changes(input, [DurableState.upsert("issue", { id, count })])),
          ({ offset }) => offset,
        ),
      ),
    run: (limit?: number) =>
      Effect.result(Projection.run(projection, limit === undefined ? {} : { limit })),
    /** Pin the next unit and lose its append. */
    crash: Effect.gen(function* () {
      const crashed = yield* Projection.run(projection).pipe(
        Effect.provideService(Out, {
          ...out,
          wire: { ...out.wire, append: () => Effect.fail(lost) },
        }),
        Effect.result,
      );

      expect(crashed._tag).toBe("Failure");
    }),
    pin: Effect.map(
      store.load(key),
      ({ record }) => Option.getOrThrow(record).pending?.ranges.input,
    ),
    /** Store the pin as a version without `firstOffset` does. */
    forgetFirstOffset: Effect.gen(function* () {
      const { record, token } = yield* store.load(key);
      const { pending, ...rest } = Option.getOrThrow(record);

      if (pending?.ranges.input === undefined) throw new Error("Expected a pinned unit");

      const { firstOffset, ...range } = pending.ranges.input;
      expect(firstOffset).toBeDefined();

      const older: CheckpointRecord = {
        ...rest,
        pending: { ...pending, ranges: { input: range } },
      };

      yield* store.compareAndSet(key, token, older);
    }),
  };
});

const unreproducible = (
  result: { readonly _tag: string; readonly failure?: unknown },
  message: string,
) => {
  if (result._tag !== "Failure" || !Schema.is(ProjectionFault)(result.failure))
    throw new Error("Expected a ProjectionFault");
  expect(result.failure.reason._tag).toBe("RangeUnreproducible");
  expect(String(result.failure.reason)).toContain(message);
};

const last = (offsets: ReadonlyArray<Offset>) => offsets[offsets.length - 1]!;

layer(withFamilies(host(), Workspace, Out))((it) => {
  it.effect("a compact with as many messages as it removed fails the retry", () =>
    Effect.gen(function* () {
      const s = yield* scenario("equal-count");
      const offsets = yield* s.write(["a", "a", "a", "a"]);
      yield* s.crash;
      expect(yield* s.pin).toMatchObject({ count: 4, firstOffset: offsets[0] });
      // The snapshot of one row is four messages too, and ends at the same offset.
      expect(yield* s.stream.compact({ through: last(offsets) })).toEqual({ removed: 4 });
      unreproducible(yield* s.run(), "its first message is at");
    }),
  );

  it.effect("a compact of a part of the range fails the retry, also without the first offset", () =>
    Effect.gen(function* () {
      for (const older of [false, true]) {
        const s = yield* scenario(`inside-${older}`);
        const offsets = yield* s.write(["a", "a", "a", "a"]);
        yield* s.crash;

        if (older) yield* s.forgetFirstOffset;
        yield* s.stream.compact({ through: offsets[1]! });
        unreproducible(yield* s.run(), older ? "message 4 is at" : "its first message is at");
      }
    }),
  );

  it.effect("a pin with and without the first offset retries the same unit", () =>
    Effect.gen(function* () {
      for (const older of [false, true]) {
        const s = yield* scenario(`same-unit-${older}`);
        yield* s.write(["a", "b"]);
        yield* s.crash;

        if (older) yield* s.forgetFirstOffset;
        const result = yield* s.run();
        expect(result).toMatchObject({ _tag: "Success", success: { units: 1, items: 2 } });
        expect(s.units).toHaveLength(2);
        // The same key as before the first offset was stored, and nothing new for the handler.
        expect(s.units[1]?.idempotencyKey).toBe(s.units[0]?.idempotencyKey);
        expect(s.units[0]?.idempotencyKey).not.toContain("firstOffset");
        expect(s.units[1]?.ranges.input).not.toHaveProperty("firstOffset");
      }
    }),
  );
});

// Pages of five messages, so that a unit can start inside a stored snapshot.
layer(withFamilies(host(5), Workspace, Out))((it) => {
  it.effect("a unit that starts inside a stored snapshot retries with success", () =>
    Effect.gen(function* () {
      const s = yield* scenario("in-snapshot");
      const offsets = yield* s.write(["a", "b", "c", "d", "e"]);
      yield* s.stream.compact({ through: last(offsets) });
      // The first page ends after the third row of the snapshot.
      expect(yield* s.run(1)).toMatchObject({ _tag: "Success", success: { items: 5 } });
      yield* s.crash;
      const pin = yield* s.pin;
      expect(pin).toMatchObject({ count: 3, nextOffset: last(offsets) });
      expect(pin?.firstOffset).toMatch(/_0*6$/);
      yield* s.write(["f"]);
      // This compact removes nothing, so the pin stays good.
      expect(yield* s.stream.compact({ through: last(offsets) })).toEqual({ removed: 0 });
      expect(yield* s.run()).toMatchObject({ _tag: "Success", success: { units: 2, items: 4 } });
      const read = yield* (yield* Out).at({ name: "in-snapshot" }).collect();
      expect(read.items).toEqual([
        "reset snapshot-start issue/a issue/b issue/c",
        "issue/d issue/e snapshot-end",
        "issue/f",
      ]);
    }),
  );
});
