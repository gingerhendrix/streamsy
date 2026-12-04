import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Layer, Effect, Option, Schema } from "effect";
import { Streamsy, MemoryStorage, StorageFault } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, ProjectionFault } from "@streamsy/projection";

class Input extends Streamsy.json<Input>()("atLeastOnce/Input", "at-least-once/input", {
  schema: Schema.Finite,
}) {}

const host = Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Input));

const seed = Effect.gen(function* () {
  const input = (yield* Input).singleton;
  yield* input.create();
  yield* input.append([1]);
});

const fault = new ProjectionFault({
  phase: "checkpoint",
  reason: new StorageFault({ operation: "test", message: "settle failed", isRetryable: true }),
});

for (const failHandler of [true, false]) {
  layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
    it.effect(
      `process without a transaction keeps the range after ${failHandler ? "handler" : "settle"} failure`,
      () =>
        Effect.gen(function* () {
          yield* seed;
          const keys: string[] = [];
          const batches: number[][] = [];
          let failed = false;

          const projection = Projection.process({
            id: "effect",
            inputs: { input: Input },
            process: (batch, unit) =>
              Effect.gen(function* () {
                keys.push(unit.idempotencyKey);
                batches.push([...batch.input.items]);

                if (failHandler && !failed) {
                  failed = true;

                  return yield* Effect.fail("handler-error");
                }

                return yield* Effect.void;
              }),
          }).singleton;

          const store = yield* CheckpointStore;

          const first = yield* Projection.pass(projection).pipe(
            Effect.provideService(CheckpointStore, {
              ...store,
              compareAndSet: (key, token, record) =>
                !failHandler && record.pending === undefined
                  ? Effect.fail(fault)
                  : store.compareAndSet(key, token, record),
            }),
            Effect.result,
          );

          expect(first._tag).toBe("Failure");

          if (first._tag === "Failure")
            expect(first.failure).toEqual(failHandler ? "handler-error" : fault);
          const pinned = Option.getOrThrow((yield* store.load(projection)).record);
          expect(pinned.pending).toBeDefined();
          expect(pinned.pending?.seqs).toBeUndefined();
          yield* (yield* Input).singleton.append([2]);
          yield* Projection.pass(projection);
          expect(keys[1]).toBe(keys[0]);
          expect(batches).toEqual([[1], [1]]);
          expect(Option.getOrThrow((yield* store.load(projection)).record).pending).toBeUndefined();
          yield* Projection.run(projection);
          expect(batches).toEqual([[1], [1], [2]]);
        }),
    );
  });
}

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect(
    "a failed pin never runs the handler and a write path that does not pin cannot resume it",
    () =>
      Effect.gen(function* () {
        yield* seed;
        let calls = 0;

        const base = Projection.process({
          id: "pin-first",
          inputs: { input: Input },
          process: () => {
            calls += 1;

            return Effect.void;
          },
        }).singleton;

        const projection = { ...base };
        const store = yield* CheckpointStore;

        const blocked = yield* Projection.run(projection).pipe(
          Effect.provideService(CheckpointStore, {
            ...store,
            compareAndSet: () => Effect.fail(fault),
          }),
          Effect.result,
        );

        expect(blocked._tag).toBe("Failure");
        expect(calls).toBe(0);
        yield* Projection.run({ ...projection, process: () => Effect.fail("keep pin") }).pipe(
          Effect.result,
        );

        // The pinned unit belongs to process. The fold path, which never pins, cannot resume it.
        const { writePath } = Projection.fold({
          id: "pin-first",
          inputs: { input: Input },
          state: { schema: Schema.Finite, initial: 0 },
          fold: (sum: number) => sum,
        }).singleton;

        const rejected = yield* Projection.run({ ...projection, writePath }).pipe(Effect.result);
        expect(rejected).toMatchObject({
          _tag: "Failure",
          failure: { phase: "load", reason: { _tag: "InvalidRecord" } },
        });
        expect(calls).toBe(0);
      }),
  );
});

layer(Layer.merge(host, CheckpointStore.layerMemory))((it) => {
  it.effect(
    "a removal after an at-least-once pin keeps the pin and fails range-unreproducible",
    () =>
      Effect.gen(function* () {
        yield* seed;
        const seen: { items: readonly number[]; gone: boolean }[] = [];

        const bound = Projection.process({
          id: "gone-pending",
          inputs: { input: Input },
          process: (batch) =>
            Effect.sync(() => {
              seen.push({ items: batch.input.items, gone: batch.input.gone === true });
            }),
        }).singleton;

        const store = yield* CheckpointStore;
        expect(
          (yield* Projection.run(bound).pipe(
            Effect.provideService(CheckpointStore, {
              ...store,
              compareAndSet: (key, token, record) =>
                record.pending === undefined
                  ? Effect.fail(fault)
                  : store.compareAndSet(key, token, record),
            }),
            Effect.result,
          ))._tag,
        ).toBe("Failure");
        yield* (yield* Input).singleton.remove();
        const result = yield* Projection.run(bound).pipe(Effect.result);
        expect(result._tag === "Failure" && result.failure.reason._tag).toBe("RangeUnreproducible");
        expect(seen).toEqual([{ items: [1], gone: false }]);
        expect(Option.isSome((yield* store.load(bound)).record)).toBe(true);
      }),
  );
});
