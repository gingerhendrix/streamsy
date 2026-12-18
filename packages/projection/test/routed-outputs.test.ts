/* oxlint-disable effecttsgo/strict-effect-provide -- Each test entry point provisions its own isolated SQLite host. */
import { expect, test } from "vitest";
import { it } from "@effect/vitest";
import { Array, Effect, Layer, Option, Schedule, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { TestClock } from "effect/testing";
import { StorageFault, Streamsy } from "@streamsy/core";
import { OWNER_RECORDS_LIST_UNSUPPORTED, newOwnerId, ZERO_OFFSET } from "@streamsy/core/internal";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  Projection,
  ProjectionFault,
  type ProjectionKey,
  UnsupportedComposition,
} from "@streamsy/projection";
import { fromStore, recordKey } from "@streamsy/projection/checkpoint";
import { eventually } from "./support/eventually.ts";
import { withFamilies } from "./support/families.ts";
import { Accepted, Numbers, Rows, accepted, output } from "./support/generation-outputs.ts";
import { layerSqlite } from "./support/sqlite.ts";
import { currentRecords, defectMessage, withRecords } from "./support/owner-parts.ts";

class Source extends Streamsy.json<Source>()("Routed/Source", "routed/source/:workspace", {
  params: { workspace: Schema.String },
  schema: Schema.Struct({ date: Schema.String, n: Schema.Finite }),
}) {}

class Output extends Streamsy.json<Output>()(
  "Routed/Output",
  "routed/out/:workspace/:date/g/:generation",
  {
    params: { workspace: Schema.String, date: Schema.String, generation: Schema.FiniteFromString },
    schema: Schema.Finite,
  },
) {}

const params = { workspace: "w" };

const at = (date: string, generation = 1) => ({ ...params, date, generation });

const outputs = { out: Projection.perGeneration(Output, "generation", { routeBy: ["date"] }) };

const definition = {
  id: "routed",
  params: { workspace: Schema.String },
  inputs: { source: Source },
  outputs,
  transaction: true as const,
};

const declaration = (
  generation = 1,
  cleanup?: (key: ProjectionKey) => Effect.Effect<void, ProjectionFault>,
) =>
  Projection.process({
    ...definition,
    cleanup,
    generation,
    bindingRetry: { schedule: Schedule.spaced("1 second") },
    process: (batch, _unit, { outputs: { out } }) =>
      Effect.gen(function* () {
        const { wire } = yield* Output;

        for (const { date, n } of batch.source.items) {
          const address = yield* out.open({ date });
          yield* Streams.append(address, [n]).pipe(Effect.provideService(StreamsWriter, wire));
        }
      }),
  });

const seed = (items: Array.NonEmptyReadonlyArray<{ readonly date: string; readonly n: number }>) =>
  Effect.gen(function* () {
    const source = yield* Source;
    yield* source.at(params).create();
    yield* source.at(params).append(items);
  });

const retiredRoutes = (result: "closed" | "removed") =>
  Array.map(["one", "two"], (date) => ({ output: "out", id: Output.address(at(date)).id, result }));

const host = withFamilies(layerSqlite(), Source, Output);

it.live("absent routed forget skips removal when owner-record listing is unsupported", () =>
  Effect.gen(function* () {
    const owner = yield* currentRecords;

    const fault = new StorageFault({
      operation: OWNER_RECORDS_LIST_UNSUPPORTED,
      message: "Owner-record listing is unsupported",
      isRetryable: false,
    });

    const noListing = withRecords({ ...owner, list: () => Effect.fail(fault) });

    // An absent checkpoint has nothing to remove.
    const absent = withRecords({
      ...owner,
      list: () => Effect.fail(fault),
      remove: (key) =>
        key.startsWith('["streamsy.projection.v1"')
          ? Effect.die("Unexpected checkpoint removal")
          : owner.remove(key),
    });

    let cleaned = 0;
    const cleanup = () => Effect.sync(() => void (cleaned += 1));

    yield* Projection.forget(declaration().at(params)).pipe(absent);
    yield* Projection.forget(declaration(1, cleanup).at(params)).pipe(absent);
    expect(cleaned).toBe(1);

    const binding = declaration().at(params);
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    const source = yield* Source;
    yield* source.wire.remove(Source.address(params).id);
    expect(yield* Projection.run(binding).pipe(noListing, Effect.flip)).toMatchObject({
      reason: { _tag: "UnsupportedComposition" },
    });
    const store = yield* CheckpointStore;
    expect(Option.getOrThrow((yield* store.load(binding)).record).ended).toBe(true);
    expect(yield* store.routes!.state(binding, "out", Output.address(at("one")).id)).toBe("live");
  }).pipe(Effect.provide(host)),
);

it.live(
  "absent routed forget propagates owner-record listing failures other than unsupported",
  () =>
    Effect.gen(function* () {
      const owner = yield* currentRecords;

      const fault = new StorageFault({
        operation: "records.list",
        message: "Listing failed",
        isRetryable: true,
      });

      const failedListing = withRecords({
        ...owner,
        list: () => Effect.fail(fault),
      });

      expect(
        yield* Projection.forget(declaration().at(params)).pipe(failedListing, Effect.flip),
      ).toMatchObject({ reason: { _tag: "StorageFault" }, cause: fault });
    }).pipe(Effect.provide(host)),
);

it.live("the absent-checkpoint listing exception does not hide a route write failure", () =>
  Effect.gen(function* () {
    const unsupported = new ProjectionFault({
      phase: "checkpoint",
      reason: new UnsupportedComposition({ message: "The adapter cannot write route records" }),
    });

    const { routes } = fromStore({
      list: () => Effect.succeed([["route", "{}"]]),
      read: () => Effect.succeedNone,
      write: () => Effect.fail(unsupported),
      remove: () => Effect.void,
      withTransaction: (effect) => effect,
    });

    expect(
      yield* routes!
        .forget(declaration().at(params), { ignoreUnsupportedList: true })
        .pipe(Effect.flip),
    ).toBe(unsupported);
  }),
);

it.live("opens two routes lazily, reuses them, and preserves older generations", () =>
  Effect.gen(function* () {
    const binding = declaration().at(params);
    const newer = declaration(2).at(params);
    const target = yield* Output;
    const store = yield* CheckpointStore;
    const routes = store.routes!;

    yield* Projection.createOutputs(binding);
    expect(binding.streams).toEqual({});
    expect(yield* target.at(at("one")).head().pipe(Effect.result)).toMatchObject({
      failure: { _tag: "StreamNotFound" },
    });
    yield* target.at(at("one")).create();
    yield* seed([
      { date: "one", n: 1 },
      { date: "two", n: 2 },
      { date: "two", n: 3 },
    ]);

    yield* Projection.run(binding);
    expect(yield* routes.list(binding)).toEqual([
      { output: "out", streamId: Output.address(at("one")).id },
      { output: "out", streamId: Output.address(at("two")).id },
    ]);
    expect(yield* store.list!("routed")).toEqual([{ generation: 1, params }]);
    expect((yield* target.at(at("one")).collect()).items).toEqual([1]);
    expect((yield* target.at(at("two")).collect()).items).toEqual([2, 3]);

    yield* seed([{ date: "one", n: 4 }]);

    const noStreamRead = {
      ...target,
      wire: {
        ...target.wire,
        create: () => Effect.die("Opened route was created again"),
        head: () => Effect.die("Opened route was checked again"),
      },
    };

    yield* Projection.run(binding).pipe(Effect.provideService(Output, noStreamRead));
    const before = yield* target.wire.read(Output.address(at("one")).id, { offset: ZERO_OFFSET });
    yield* Projection.run(newer);
    expect((yield* target.at(at("one", 2)).collect()).items).toEqual([1, 4]);
    expect(yield* target.wire.read(Output.address(at("one")).id, { offset: ZERO_OFFSET })).toEqual(
      before,
    );
    expect(yield* routes.list(binding)).toHaveLength(2);
    expect(yield* routes.list(newer)).toHaveLength(2);
  }).pipe(Effect.provide(host)),
);

it.live("a route value that cannot form a stream id fails with InvalidStreamParams", () =>
  Effect.gen(function* () {
    const binding = declaration().at(params);
    yield* seed([{ date: "a/b", n: 1 }]);

    const fault = yield* Projection.run(binding).pipe(Effect.flip);
    expect(fault).toMatchObject({
      _tag: "ProjectionFault",
      phase: "handler",
      reason: { _tag: "InvalidStreamParams", parameter: "date" },
    });
  }).pipe(Effect.provide(host)),
);

it.live("rolls back a new route, its append and checkpoint when another route is populated", () =>
  Effect.gen(function* () {
    const binding = declaration().at(params);
    const target = yield* Output;
    const store = yield* CheckpointStore;
    yield* target.at(at("populated")).create();
    yield* target.at(at("populated")).append([9]);
    yield* seed([
      { date: "new", n: 1 },
      { date: "populated", n: 2 },
    ]);

    expect(yield* Projection.run(binding).pipe(Effect.result)).toMatchObject({
      failure: {
        reason: { _tag: "OutputRejected" },
        message: expect.stringContaining("must start empty and open"),
      },
    });
    expect((yield* store.load(binding)).record).toEqual(Option.none());
    expect(yield* store.routes!.list(binding)).toEqual([]);
    expect(yield* target.at(at("new")).head().pipe(Effect.result)).toMatchObject({
      failure: { _tag: "StreamNotFound" },
    });
    expect((yield* target.at(at("populated")).collect()).items).toEqual([9]);
  }).pipe(Effect.provide(host)),
);

it.live("keeps closed routes for a later removal and makes retirement repeatable", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const store = yield* CheckpointStore;
    yield* seed([
      { date: "one", n: 1 },
      { date: "two", n: 2 },
    ]);
    yield* Projection.run(binding);

    const retire = (streams: "close" | "remove") =>
      Projection.retire(spec, params, { generation: 1, streams });

    expect(yield* retire("close")).toEqual({
      record: "retired",
      streams: retiredRoutes("closed"),
    });
    expect(yield* store.routes!.list(binding)).toHaveLength(2);
    yield* Projection.forget(binding);
    expect(yield* store.routes!.state(binding, "out", Output.address(at("one")).id)).toBe("live");
    expect(yield* retire("remove")).toEqual({
      record: "already-retired",
      streams: retiredRoutes("removed"),
    });
    expect(yield* store.routes!.list(binding)).toEqual([]);
    expect(yield* retire("remove")).toEqual({
      record: "already-retired",
      streams: [],
    });
    expect(yield* store.load(binding).pipe(Effect.result)).toMatchObject({
      failure: { reason: { _tag: "RetiredGeneration" } },
    });
  }).pipe(Effect.provide(host)),
);

it.live("case A: explicit forget preserves all routes for retirement", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const target = yield* Output;
    yield* seed([
      { date: "one", n: 1 },
      { date: "two", n: 2 },
    ]);
    yield* Projection.run(binding);
    yield* Projection.forget(binding);

    expect(yield* Projection.retire(spec, params, { generation: 1 })).toEqual({
      record: "retired",
      streams: retiredRoutes("removed"),
    });

    for (const date of ["one", "two"]) {
      expect(yield* target.at(at(date)).head().pipe(Effect.flip)).toMatchObject({
        _tag: "StreamNotFound",
      });
    }
  }).pipe(Effect.provide(host)),
);

it.live("case B: a gone input preserves all routes for retirement", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const source = yield* Source;
    const target = yield* Output;
    const store = yield* CheckpointStore;
    yield* seed([
      { date: "one", n: 1 },
      { date: "two", n: 2 },
    ]);
    yield* Projection.run(binding);
    yield* source.wire.remove(Source.address(params).id);
    expect((yield* Projection.run(binding)).status).toBe("source-closed");
    expect((yield* store.load(binding)).token).toBe("0");

    expect(yield* Projection.retire(spec, params, { generation: 1 })).toEqual({
      record: "retired",
      streams: retiredRoutes("removed"),
    });

    for (const date of ["one", "two"]) {
      expect(yield* target.at(at(date)).head().pipe(Effect.flip)).toMatchObject({
        _tag: "StreamNotFound",
      });
    }
  }).pipe(Effect.provide(host)),
);

it.live("replay after forget reclaims a route only if its stream starts empty and open", () =>
  Effect.gen(function* () {
    const binding = declaration().at(params);
    const store = yield* CheckpointStore;
    const records = yield* currentRecords;
    const routes = store.routes!;
    const target = yield* Output;
    const id = Output.address(at("one")).id;
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    yield* Projection.forget(binding);
    expect(yield* routes.has(binding, "out", id)).toBe(true);
    expect(yield* routes.state(binding, "out", id)).toBe("forgotten");
    expect(yield* records.list('["streamsy.projection.routed.v1",')).toEqual([
      [expect.any(String), '{"forgotten":true}'],
    ]);
    expect(yield* Projection.run(binding).pipe(Effect.result)).toMatchObject({
      failure: { reason: { _tag: "OutputRejected" } },
    });
    expect((yield* store.load(binding)).token).toBe("0");
    expect(yield* routes.state(binding, "out", id)).toBe("forgotten");
    expect((yield* target.at(at("one")).collect()).items).toEqual([1]);

    yield* target.wire.remove(id);
    yield* Projection.run(binding);
    expect(yield* routes.state(binding, "out", id)).toBe("live");
    expect((yield* target.at(at("one")).collect()).items).toEqual([1]);
  }).pipe(Effect.provide(host)),
);

it.live("after forget, reopening one route leaves the other forgotten", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const target = yield* Output;
    const store = yield* CheckpointStore;
    const routes = store.routes!;
    const one = Output.address(at("one")).id;
    const two = Output.address(at("two")).id;
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    yield* seed([{ date: "two", n: 2 }]);
    yield* Projection.run(binding);
    yield* Projection.forget(binding);
    yield* target.wire.remove(one);

    yield* Projection.run(binding, { limit: 1 });
    expect(yield* routes.state(binding, "out", one)).toBe("live");
    expect(yield* routes.state(binding, "out", two)).toBe("forgotten");
    const before = yield* store.load(binding);
    expect(yield* Projection.run(binding).pipe(Effect.flip)).toMatchObject({
      reason: { _tag: "OutputRejected" },
    });
    expect(yield* store.load(binding)).toEqual(before);
    expect((yield* target.at(at("two")).collect()).items).toEqual([2]);

    yield* Projection.retire(spec, params, { generation: 1, streams: "close" });
    expect(yield* routes.state(binding, "out", one)).toBe("live");
    expect(yield* routes.state(binding, "out", two)).toBe("forgotten");
    expect(yield* Projection.retire(spec, params, { generation: 1 })).toMatchObject({
      record: "already-retired",
      streams: retiredRoutes("removed"),
    });
  }).pipe(Effect.provide(withFamilies(layerSqlite(1), Source, Output))),
);

it.live("a failed unit rolls back a successful reclaim of a forgotten route", () =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const routes = store.routes!;
    const target = yield* Output;
    const id = Output.address(at("one")).id;
    const binding = declaration().at(params);
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    yield* Projection.forget(binding);
    yield* target.wire.remove(id);

    const failing = Projection.process({
      ...definition,
      process: (_batch, _unit, { outputs: { out } }) =>
        Effect.gen(function* () {
          yield* out.open({ date: "one" });
          expect(yield* routes.state(binding, "out", id)).toBe("live");

          return yield* Effect.fail("rollback");
        }),
    }).at(params);

    expect(yield* Projection.run(failing).pipe(Effect.flip)).toBe("rollback");
    expect(yield* routes.state(binding, "out", id)).toBe("forgotten");
    expect((yield* store.load(binding)).token).toBe("0");
    expect(yield* target.at(at("one")).head().pipe(Effect.flip)).toMatchObject({
      _tag: "StreamNotFound",
    });
  }).pipe(Effect.provide(host)),
);

type Binding = ReturnType<ReturnType<typeof declaration>["at"]>;

const removals = [
  {
    name: "a bare-key forget",
    remove: (binding: Binding) =>
      Projection.forget({
        id: binding.id,
        generation: binding.generation,
        params: binding.params,
        writePath: binding.writePath,
      }),
  },
  {
    name: "CheckpointStore.remove",
    remove: (binding: Binding) =>
      Effect.gen(function* () {
        const store = yield* CheckpointStore;
        yield* store.remove(binding);
      }),
  },
] as const;

for (const { name, remove } of removals)
  it.live(`a rebuild after ${name} does not append to a stream of the old run`, () =>
    Effect.gen(function* () {
      const spec = declaration();
      const binding = spec.at(params);
      const store = yield* CheckpointStore;
      const routes = store.routes!;
      const target = yield* Output;
      const id = Output.address(at("one")).id;
      yield* seed([{ date: "one", n: 1 }]);
      yield* Projection.run(binding);
      yield* remove(binding);
      expect(Option.isNone((yield* store.load(binding)).record)).toBe(true);
      expect(yield* routes.state(binding, "out", id)).toBe("live");

      expect(yield* Projection.run(binding).pipe(Effect.flip)).toMatchObject({
        reason: { _tag: "OutputRejected" },
      });
      expect((yield* target.at(at("one")).collect()).items).toEqual([1]);
      expect(Option.isNone((yield* store.load(binding)).record)).toBe(true);

      yield* target.wire.remove(id);
      yield* Projection.run(binding);
      expect(yield* routes.state(binding, "out", id)).toBe("live");
      expect((yield* target.at(at("one")).collect()).items).toEqual([1]);
    }).pipe(Effect.provide(host)),
  );

it.live("a failing forget cleanup restores a live route and its checkpoint", () =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const routes = store.routes!;
    const id = Output.address(at("one")).id;

    const failure = new ProjectionFault({
      phase: "checkpoint",
      reason: new StorageFault({ operation: "test", message: "Cleanup failed", isRetryable: true }),
    });

    const cleanup = (key: ProjectionKey) =>
      Effect.gen(function* () {
        expect(yield* routes.state(key, "out", id)).toBe("forgotten");
        expect((yield* store.load(key)).token).toBe("0");

        return yield* failure;
      });

    const binding = declaration(1, cleanup).at(params);
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    const before = yield* store.load(binding);

    expect(yield* Projection.forget(binding).pipe(Effect.flip)).toBe(failure);
    expect(yield* routes.state(binding, "out", id)).toBe("live");
    expect(yield* store.load(binding)).toEqual(before);
  }).pipe(Effect.provide(host)),
);

it.live("a forgotten route still prevents another output from claiming its stream", () =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const routes = store.routes!;
    const target = yield* Output;
    const id = Output.address(at("one")).id;
    const binding = declaration().at(params);
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    yield* Projection.forget(binding);
    yield* target.wire.remove(id);

    const overlap = Projection.process({
      ...definition,
      outputs: { ...outputs, alias: outputs.out },
      process: (_batch, _unit, { outputs: { alias } }) =>
        alias.open({ date: "one" }).pipe(Effect.asVoid),
    }).at(params);

    expect(yield* Projection.run(overlap).pipe(Effect.flip)).toMatchObject({
      reason: { _tag: "OutputRejected" },
    });
    expect((yield* store.load(binding)).token).toBe("0");
    expect(yield* routes.state(binding, "out", id)).toBe("forgotten");
    expect(yield* routes.state(binding, "alias", id)).toBe("absent");
    expect(yield* target.at(at("one")).head().pipe(Effect.flip)).toMatchObject({
      _tag: "StreamNotFound",
    });
  }).pipe(Effect.provide(host)),
);

it.live("forget marks routes of an undecodable or absent checkpoint for retirement", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const records = yield* currentRecords;
    const store = yield* CheckpointStore;
    const routes = store.routes!;
    const one = Output.address(at("one")).id;
    const two = Output.address(at("two")).id;
    const slot = recordKey(binding);
    yield* seed([
      { date: "one", n: 1 },
      { date: "two", n: 2 },
    ]);
    yield* Projection.run(binding);
    yield* records.write(slot, "{}");

    yield* Projection.forget(binding);
    expect(yield* records.read(slot)).toEqual(Option.none());
    expect(yield* routes.state(binding, "out", one)).toBe("forgotten");
    expect(yield* routes.state(binding, "out", two)).toBe("forgotten");

    yield* routes.add(binding, "out", two);
    yield* Projection.forget(binding);
    expect(yield* records.read(slot)).toEqual(Option.none());
    expect(yield* routes.state(binding, "out", two)).toBe("forgotten");

    expect(yield* Projection.retire(spec, params, { generation: 1 })).toMatchObject({
      record: "retired",
      streams: retiredRoutes("removed"),
    });
    expect(yield* routes.state(binding, "out", one)).toBe("absent");
    expect(yield* routes.state(binding, "out", two)).toBe("absent");
  }).pipe(Effect.provide(host)),
);

it.effect("a missing live route rolls back and the attached handler retries StreamNotFound", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const target = yield* Output;
    const store = yield* CheckpointStore;
    const routes = store.routes!;
    const id = Output.address(at("one")).id;
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    const before = yield* store.load(binding);
    yield* target.wire.remove(id);
    yield* seed([{ date: "one", n: 2 }]);

    expect(yield* Projection.run(binding).pipe(Effect.flip)).toMatchObject({
      _tag: "StreamNotFound",
    });
    expect(yield* store.load(binding)).toEqual(before);
    expect(yield* routes.state(binding, "out", id)).toBe("live");

    yield* Layer.build(Projection.attach(spec));
    const registry = yield* Projection.Registry;
    yield* registry.schedule(binding);
    const failed = registry.failed(spec);

    const failure = Option.some({
      isRetryable: true,
      message: expect.stringContaining("StreamNotFound"),
    });

    expect(yield* eventually(failed, (rows) => rows[0]?.attempts === 1)).toMatchObject([
      { attempts: 1, stopped: false, failure },
    ]);
    yield* TestClock.adjust("1 second");
    expect(yield* eventually(failed, (rows) => rows[0]?.attempts === 2)).toMatchObject([
      { attempts: 2, stopped: false, failure },
    ]);
    expect(yield* store.load(binding)).toEqual(before);
    expect(yield* routes.state(binding, "out", id)).toBe("live");
  }).pipe(Effect.provide(Projection.Registry.layer.pipe(Layer.provideMerge(host)))),
);

it.live("forget and retire keep route records of a and ab separate", () =>
  Effect.gen(function* () {
    const a = Projection.process({
      ...definition,
      id: "a",
      process: (_, __, { outputs: { out } }) => out.open({ date: "one" }).pipe(Effect.asVoid),
    });

    const ab = Projection.process({
      ...definition,
      id: "ab",
      process: (_, __, { outputs: { out } }) => out.open({ date: "two" }).pipe(Effect.asVoid),
    });

    const shorter = a.at(params);
    const longer = ab.at(params);
    const { routes } = yield* CheckpointStore;
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(shorter);
    yield* Projection.run(longer);
    yield* Projection.forget(shorter);

    const streamId = Output.address(at("two")).id;
    expect(yield* routes!.state(longer, "out", streamId)).toBe("live");
    yield* Projection.retire(a, params, { generation: 1 });
    expect(yield* routes!.list(shorter)).toEqual([]);
    expect(yield* routes!.list(longer)).toEqual([{ output: "out", streamId }]);
    expect((yield* (yield* Output).at(at("two")).head()).offset).toBe(ZERO_OFFSET);
  }).pipe(Effect.provide(host)),
);

it.live("a malformed route value fails open and leaves the stream discoverable for retire", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const records = yield* currentRecords;
    const store = yield* CheckpointStore;
    const target = yield* Output;
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    const entries = yield* records.list('["streamsy.projection.routed.v1",');
    const [slot] = entries[0]!;
    yield* records.write(slot, '{"forgotten":false}');
    yield* seed([{ date: "one", n: 2 }]);
    const before = yield* store.load(binding);
    expect(yield* Projection.run(binding).pipe(Effect.flip)).toMatchObject({
      reason: { _tag: "InvalidRecord" },
    });
    expect(yield* store.load(binding)).toEqual(before);
    expect((yield* target.at(at("one")).collect()).items).toEqual([1]);
    expect(yield* Projection.retire(spec, params, { generation: 1 })).toMatchObject({
      streams: [{ output: "out", id: Output.address(at("one")).id, result: "removed" }],
    });
    expect(yield* target.at(at("one")).head().pipe(Effect.flip)).toMatchObject({
      _tag: "StreamNotFound",
    });
  }).pipe(Effect.provide(host)),
);

it.live("retires an undecodable checkpoint and removes its routed streams directly", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const records = yield* currentRecords;
    const target = yield* Output;
    const store = yield* CheckpointStore;
    const slot = recordKey(binding);
    yield* seed([
      { date: "one", n: 1 },
      { date: "two", n: 2 },
    ]);
    yield* Projection.run(binding);
    yield* records.write(slot, "{}");
    expect(yield* store.load(binding).pipe(Effect.flip)).toMatchObject({
      reason: { _tag: "InvalidRecord" },
    });

    const retire = Projection.retire(spec, params, { generation: 1 });
    expect(yield* retire).toMatchObject({
      record: "retired",
      streams: retiredRoutes("removed"),
    });
    expect(yield* records.read(slot)).toEqual(Option.some('{"version":1,"retired":{}}'));
    expect(yield* store.routes!.list(binding)).toEqual([]);

    for (const date of ["one", "two"]) {
      expect(yield* target.at(at(date)).head().pipe(Effect.flip)).toMatchObject({
        _tag: "StreamNotFound",
      });
    }

    expect((yield* retire).record).toBe("already-retired");
  }).pipe(Effect.provide(host)),
);

it.live("retire propagates a storage failure when replacing an undecodable checkpoint", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const records = yield* currentRecords;
    const sql = yield* SqlClient.SqlClient;
    const store = yield* CheckpointStore;
    const target = yield* Output;
    const slot = recordKey(binding);
    yield* seed([{ date: "one", n: 1 }]);
    yield* Projection.run(binding);
    yield* records.write(slot, "{}");
    yield* sql`
      CREATE TRIGGER fail_tombstone BEFORE UPDATE ON streamsy_owner_records
      BEGIN SELECT RAISE(ABORT, 'cannot write tombstone'); END
    `;

    expect(
      yield* Projection.retire(spec, params, { generation: 1 }).pipe(Effect.flip),
    ).toMatchObject({
      phase: "checkpoint",
      reason: { _tag: "StorageFault", operation: "records.write" },
    });
    expect(yield* records.read(slot)).toEqual(Option.some("{}"));
    expect(yield* store.routes!.state(binding, "out", Output.address(at("one")).id)).toBe("live");
    expect((yield* target.at(at("one")).collect()).items).toEqual([1]);
  }).pipe(Effect.provide(host)),
);

it.live("retire reports streams in code-unit id order within one routed output", () =>
  Effect.gen(function* () {
    const spec = declaration();
    yield* seed([
      { date: "zeta", n: 1 },
      { date: "alpha", n: 2 },
      { date: "Mid", n: 3 },
    ]);
    yield* Projection.run(spec.at(params));

    expect(yield* Projection.retire(spec, params, { generation: 1 })).toEqual({
      record: "retired",
      streams: Array.map(["Mid", "alpha", "zeta"], (date) => ({
        output: "out",
        id: Output.address(at(date)).id,
        result: "removed",
      })),
    });
  }).pipe(Effect.provide(host)),
);

it.live("sorts a mixed retirement by output and id and cleans routes in that order", () =>
  Effect.gen(function* () {
    const plainParams = { workspace: "unwrapped", rev: 1 };

    const spec = Projection.process({
      ...definition,
      outputs: {
        zRoute: outputs.out,
        shared: Projection.perGeneration(Rows, "rev", { shared: true }),
        aOwned: output,
        ARoute: outputs.out,
        plain: Numbers.address(plainParams),
      },
      frontier: accepted,
      process: (batch, _unit, { outputs: handles }) =>
        Effect.gen(function* () {
          for (const { date } of batch.source.items) {
            const handle = date === "first" ? handles.zRoute : handles.ARoute;
            yield* handle.open({ date });
          }
        }),
    });

    const nums = yield* Numbers;
    const target = yield* Output;
    yield* nums.at(plainParams).create();
    yield* seed([
      { date: "first", n: 1 },
      { date: "zeta", n: 2 },
      { date: "alpha", n: 3 },
      { date: "Mid", n: 4 },
    ]);
    yield* Projection.run(spec.at(params));

    const removed: string[] = [];

    const traced: typeof target = {
      ...target,
      wire: {
        ...target.wire,
        remove: (id) =>
          Effect.sync(() => {
            removed.push(id);
          }).pipe(Effect.andThen(target.wire.remove(id))),
      },
    };

    const mid = Output.address(at("Mid")).id;
    const alpha = Output.address(at("alpha")).id;
    const zeta = Output.address(at("zeta")).id;
    const first = Output.address(at("first")).id;
    expect(
      yield* Projection.retire(spec, params, { generation: 1 }).pipe(
        Effect.provideService(Output, traced),
      ),
    ).toEqual({
      record: "retired",
      streams: [
        {
          output: "@streamsy/accepted",
          id: Accepted.address({ ...params, epoch: 1 }).id,
          result: "removed",
        },
        { output: "ARoute", id: mid, result: "removed" },
        { output: "ARoute", id: alpha, result: "removed" },
        { output: "ARoute", id: zeta, result: "removed" },
        { output: "aOwned", id: Numbers.address({ ...params, rev: 1 }).id, result: "removed" },
        { output: "shared", id: Rows.address({ ...params, rev: 1 }).id, result: "shared" },
        { output: "zRoute", id: first, result: "removed" },
      ],
    });
    expect(removed).toEqual([mid, alpha, zeta, first]);
    expect((yield* nums.at(plainParams).head()).offset).toBe(ZERO_OFFSET);
    expect((yield* (yield* Rows).at({ ...params, rev: 1 }).head()).closed).toBe(false);
  }).pipe(Effect.provide(withFamilies(layerSqlite(), Source, Output, Numbers, Rows, Accepted))),
);

it.live("requires a process transaction and dies on a routed output on another owner", () =>
  Effect.gen(function* () {
    const target = yield* Output;
    yield* seed([{ date: "one", n: 1 }]);

    const binding = Projection.process({
      ...definition,
      prepare: (_batch, _unit, context) => context.outputs.out.open({ date: "one" }),
      process: () => Effect.void,
    }).at(params);

    expect(yield* Projection.run(binding).pipe(Effect.result)).toMatchObject({
      failure: {
        reason: { _tag: "UnsupportedComposition" },
        message: expect.stringContaining("process transaction"),
      },
    });
    expect(
      defectMessage(
        yield* Projection.run(declaration().at(params)).pipe(
          Effect.provideService(Output, { ...target, owner: newOwnerId("foreign") }),
          Effect.exit,
        ),
      ),
    ).toContain("routed output out at");
  }).pipe(Effect.provide(host)),
);

it.live("fails retirement without listing support and rolls back its tombstone", () =>
  Effect.gen(function* () {
    const spec = declaration();
    const binding = spec.at(params);
    const store = yield* CheckpointStore;
    yield* seed([{ date: "one", n: 1 }]);

    const records = yield* currentRecords;

    const limited = withRecords({
      ...records,
      list: () =>
        Effect.fail(
          new StorageFault({
            operation: OWNER_RECORDS_LIST_UNSUPPORTED,
            message: "Owner cannot list records",
            isRetryable: false,
          }),
        ),
    });

    yield* Projection.run(binding);
    const before = yield* store.load(binding);

    const failed = yield* Projection.retire(spec, params, { generation: 1 }).pipe(
      limited,
      Effect.flip,
    );

    expect(failed).toMatchObject({
      reason: { _tag: "UnsupportedComposition", message: "Owner cannot list records" },
    });
    expect(yield* store.load(binding)).toEqual(before);
    expect((yield* (yield* Output).at(at("one")).collect()).items).toEqual([1]);
  }).pipe(Effect.provide(host)),
);

const process = () => Effect.void;

test("rejects unsupported routed declarations at runtime", () => {
  expect(() =>
    Projection.process({
      ...definition,
      params: { ...definition.params, date: Schema.String },
      // @ts-expect-error A routed parameter cannot come from the binding.
      outputs,
      process,
    }),
  ).toThrow(/must not be a generation or projection parameter/);

  expect(() =>
    Projection.process({
      ...definition,
      outputs: {
        // @ts-expect-error A shared generation cannot be routed.
        out: Projection.perGeneration(Output, "generation", { routeBy: ["date"], shared: true }),
      },
      process,
    }),
  ).toThrow(/cannot be shared/);

  expect(() =>
    Projection.process({
      ...definition,
      // @ts-expect-error Only declared route names are accepted.
      outputs: { out: Projection.perGeneration(Output, "generation", { routeBy: ["missing"] }) },
      process,
    }),
  ).toThrow(/must be a route parameter/);

  const { transaction: _transaction, ...withoutTransaction } = definition;
  const atLeastOnce = { ...withoutTransaction, process };
  // @ts-expect-error Routed outputs need the owner transaction.
  expect(() => Projection.process(atLeastOnce)).toThrow(
    "Projection routed: routed outputs require transaction: true.",
  );

  const emitter = { ...definition, emit: () => ({}) };
  // @ts-expect-error Routed output requires a process handler.
  expect(() => Projection.emit(emitter)).toThrow(/require Projection.process/);
});
