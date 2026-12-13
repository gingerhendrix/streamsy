/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provisions its own isolated SQLite host. */
import { expect } from "vitest";
import { it } from "@effect/vitest";
import { Effect, Schema } from "effect";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { Facts, Numbers, numbers, output } from "./support/generation-outputs.ts";
import { Dated, host, ids, missing, owned, routeList, seed } from "./support/owned-streams.ts";

// `true` lands in the storage owner's transaction, `undefined` pins producer positions.
for (const transaction of [true, undefined] as const) {
  const name = transaction ? "transaction" : "producer";

  it.effect(`${name}: the first unit records each owned generation output`, () =>
    Effect.gen(function* () {
      const params = { workspace: "first" };
      const binding = numbers(transaction, 1).at(params);

      yield* seed(params.workspace);
      expect(yield* routeList(binding)).toEqual([]);
      yield* Projection.run(binding);
      expect(yield* routeList(binding)).toEqual(owned(params.workspace));
    }).pipe(Effect.provide(host)),
  );

  it.effect(`${name}: a binding without records gets them on its next unit`, () =>
    Effect.gen(function* () {
      const params = { workspace: "older" };
      const binding = numbers(transaction, 1).at(params);
      const store = yield* CheckpointStore;

      yield* seed(params.workspace);
      yield* Projection.run(binding);
      // A binding that ran before the records existed.
      yield* store.routes!.clear(binding);
      expect(yield* routeList(binding)).toEqual([]);

      yield* (yield* Facts).at(params).append([{ id: "b", n: 2 }]);
      yield* Projection.run(binding);
      expect(yield* routeList(binding)).toEqual(owned(params.workspace));
    }).pipe(Effect.provide(host)),
  );

  it.effect(`${name}: retire cleans a recorded stream that the declaration no longer names`, () =>
    Effect.gen(function* () {
      const params = { workspace: "moved" };
      const binding = numbers(transaction, 1).at(params);
      const store = yield* CheckpointStore;
      const target = yield* Numbers;
      // The stream that an earlier route of the output named.
      const earlier = Numbers.address({ workspace: "moved-before", rev: 1 }).id;

      yield* seed(params.workspace);
      yield* Projection.run(binding);
      yield* target.at({ workspace: "moved-before", rev: 1 }).create();
      yield* store.routes!.add(binding, "numbers", earlier);

      const { streams } = yield* Projection.retire(numbers(transaction, 1), params, {
        generation: 1,
      });

      expect(streams).toEqual([
        { output: "@streamsy/accepted", id: ids(params.workspace).accepted, result: "removed" },
        { output: "numbers", id: earlier, result: "removed" },
        { output: "numbers", id: ids(params.workspace).numbers, result: "removed" },
      ]);
      expect(yield* target.wire.head(earlier).pipe(Effect.result)).toMatchObject(missing);
      expect(yield* routeList(binding)).toEqual([]);
    }).pipe(Effect.provide(host)),
  );
}

it.effect("a routed binding records its unrouted outputs after the stale-route forget", () =>
  Effect.gen(function* () {
    const params = { workspace: "routed" };
    const store = yield* CheckpointStore;

    const declaration = Projection.process({
      id: "owned-routed",
      generation: 1,
      params: { workspace: Schema.String },
      inputs: { facts: Facts },
      outputs: {
        dated: Projection.perGeneration(Dated, "rev", { routeBy: ["date"] }),
        numbers: output,
      },
      transaction: true,
      process: (batch, _unit, { outputs: { dated } }) =>
        Effect.gen(function* () {
          const { wire } = yield* Dated;

          for (const { n } of batch.facts.items) {
            const address = yield* dated.open({ date: "d" });
            yield* Streams.append(address, [n]).pipe(Effect.provideService(StreamsWriter, wire));
          }
        }),
    });

    const binding = declaration.at(params);
    const numberId = ids(params.workspace).numbers;
    const datedId = Dated.address({ ...params, date: "d", rev: 1 }).id;

    yield* seed(params.workspace);
    yield* Projection.run(binding);
    expect(yield* store.routes!.state(binding, "numbers", numberId)).toBe("live");
    expect(yield* store.routes!.state(binding, "dated", datedId)).toBe("live");

    // A bare key forgets the checkpoint and leaves both records live. The rebuild's first unit
    // marks them forgotten, then records its unrouted output again. The routed stream holds
    // the old run's rows, so the unit fails and rolls back.
    yield* Projection.forget({ ...Projection.key(binding), writePath: binding.writePath });
    yield* (yield* Facts).at(params).append([{ id: "b", n: 2 }]);
    expect(yield* Projection.run(binding).pipe(Effect.flip)).toMatchObject({
      reason: { _tag: "OutputRejected" },
    });
    expect(yield* store.routes!.state(binding, "numbers", numberId)).toBe("live");

    // Without the old stream, the first unit lands, with the unrouted record live.
    yield* (yield* Dated).wire.remove(datedId);
    yield* Projection.run(binding);
    expect(yield* store.routes!.state(binding, "numbers", numberId)).toBe("live");
    expect(yield* store.routes!.state(binding, "dated", datedId)).toBe("live");

    expect(yield* Projection.retire(declaration, params, { generation: 1 })).toEqual({
      record: "retired",
      streams: [
        { output: "dated", id: datedId, result: "removed" },
        { output: "numbers", id: numberId, result: "removed" },
      ],
    });
  }).pipe(Effect.provide(host)),
);

it.effect("producer: an output with no items in a unit has no record until it is claimed", () =>
  Effect.gen(function* () {
    const params = { workspace: "lazy" };
    const binding = numbers(undefined, 1).at(params);

    yield* (yield* Facts).at(params).create();
    yield* Projection.run(binding);
    expect(yield* routeList(binding)).toEqual([]);
    yield* (yield* Facts).at(params).append([{ id: "a", n: 1 }]);
    yield* Projection.run(binding);
    expect(yield* routeList(binding)).toEqual(owned(params.workspace));
  }).pipe(Effect.provide(host)),
);
