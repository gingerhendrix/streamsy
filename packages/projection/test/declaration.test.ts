import { Commit, StateTable } from "@streamsy/projection";
import { Streamsy } from "@streamsy/core";
import { expect, test } from "vitest";
import { it as baseIt } from "@effect/vitest";
import { Array, Effect, Layer, Option, Schema } from "effect";
import { Projection } from "@streamsy/projection";
import { recordKey } from "@streamsy/projection/checkpoint";
import { producerId } from "../src/commit/producer.ts";
import { Streams } from "@streamsy/core/protocol";
import * as FamilyFixture from "./support/families.ts";
import { memoryHost } from "./support/memory-host.ts";

class facts extends Streamsy.json<facts>()("declaration.test/facts", "facts/:workspaceId", {
  params: { workspaceId: Schema.String },
  schema: Schema.Finite,
}) {}

class config extends Streamsy.json<config>()("declaration.test/config", "config", {
  params: {},
  schema: Schema.String,
}) {}

class output extends Streamsy.json<output>()("declaration.test/output", "boards/:workspaceId", {
  params: { workspaceId: Schema.String },
  schema: Schema.Finite,
}) {}

class Frontier extends Streamsy.state<Frontier>()("declaration.test/wake", "wake", {
  params: {},
  collections: Streamsy.frontierStreamCollections,
}) {}

const common = (name: string, version: number | null | undefined) => ({
  id: `legacy-${name}`,
  params: {},
  version,
  inputs: { config },
});

const constructors = [
  [
    "fold",
    (version: number | null | undefined) =>
      Projection.fold({
        ...common("fold", version),
        state: { schema: Schema.Finite, initial: 0 },
        fold: (sum) => sum,
      }),
  ],
  [
    "process",
    (version: number | null | undefined) =>
      Projection.process({
        ...common("process", version),
        commit: Commit.transaction,
        process: () => Effect.void,
      }),
  ],
  [
    "emit",
    (version: number | null | undefined) =>
      Projection.emit({
        ...common("emit", version),
        commit: Commit.producer,
        outputs: {},
        emit: () => ({}),
      }),
  ],
  [
    "mapAccum",
    (version: number | null | undefined) =>
      Projection.mapAccum({
        ...common("mapAccum", version),
        commit: Commit.producer,
        outputs: {},
        state: { schema: Schema.Finite, initial: 0 },
        mapAccum: (sum) => [sum, {}],
      }),
  ],
  [
    "mapAccumBatch",
    (version: number | null | undefined) =>
      Projection.mapAccumBatch({
        ...common("mapAccumBatch", version),
        commit: Commit.producer,
        outputs: {},
        state: { schema: Schema.Finite, initial: 0 },
        mapAccumBatch: (sum) => [sum, {}],
      }),
  ],
  [
    "wake",
    (version: number | null | undefined) => {
      const legacy = {
        id: "legacy-wake",
        params: {},
        version,
        input: config,
        output: Frontier,
      };

      return Projection.frontier(legacy);
    },
  ],
] as const;

for (const [name, construct] of constructors) {
  test(`${name} rejects a legacy version at declaration`, () => {
    for (const version of [3, null])
      expect(() => construct(version)).toThrow(
        new RangeError(
          `Projection legacy-${name}: version was removed. Raise generation above every generation the projection has used.`,
        ),
      );
    expect(construct(undefined).generation).toBe(1);
  });
}

test("StateTable.define rejects a legacy version in its options", () => {
  const options = { frontier: undefined, version: 3 };
  const allowed = { ...options, version: undefined };
  const table = StateTable.define(Frontier, allowed);

  expect(() => StateTable.define(Frontier, options)).toThrow(
    new RangeError(
      `Projection ${table.id}: version was removed. Raise generation above every generation the projection has used.`,
    ),
  );
  expect(table.generation).toBe(1);
});

test("a declaration binds declared inputs and keeps fixed addresses", () => {
  const board = Projection.emit({
    commit: Commit.producer,
    id: "board",
    params: { workspaceId: Schema.String },
    inputs: { facts, config: config.at({}) },
    outputs: { output: output },
    emit: (entry) => Effect.succeed({ output: entry.input === "facts" ? [entry.item] : [] }),
  });

  const bound = board.at({ workspaceId: "ws-42" });

  expect(bound.commit).toBe(Commit.producer);
  expect(bound.params).toEqual({ workspaceId: "ws-42" });
  expect(bound.inputs.facts.id).toBe(facts.at({ workspaceId: "ws-42" }).id);
  expect(bound.inputs.facts.stream.key).toBe(facts.key);
  expect(bound.inputs.config.id).toBe(config.at({}).id);
  expect(bound.streams.output?.id).toBe(output.at({ workspaceId: "ws-42" }).id);
  expect(board.at({ workspaceId: "ws-7" }).inputs.config).toBe(bound.inputs.config);
  expect(Option.getOrThrow(board.parse("facts/ws-42"))).toEqual({
    workspaceId: "ws-42",
  });
  expect(Option.isNone(board.parse("config"))).toBe(true);
  expect(Option.isNone(board.parse("elsewhere/ws-42"))).toBe(true);
  expect(Option.isNone(board.parse("boards/ws-42"))).toBe(true);
});

// Golden strings recorded at febad922, before declarations replaced families.
test("record keys and producer ids match the values before declarations", () => {
  const fixed = Projection.process({
    commit: Commit.transaction,
    id: "hex-board",
    params: {},
    inputs: { config },
    process: () => Effect.void,
  }).at({});

  const coded = Projection.process({
    commit: Commit.transaction,
    id: "hex-board",
    params: { gameId: Schema.String },
    inputs: { config },
    process: () => Effect.void,
  }).at({ gameId: "game" });

  expect(recordKey(Projection.key(fixed))).toBe(
    '["streamsy.projection.v1","hex-board","1","1","{}"]',
  );
  expect(Effect.runSync(producerId(fixed.id, fixed.params))).toBe("hex-board/v1");
  expect(recordKey(Projection.key(coded))).toBe(
    '["streamsy.projection.v1","hex-board","1","1","{\\"gameId\\":\\"game\\"}"]',
  );
  expect(Effect.runSync(producerId(coded.id, coded.params))).toBe('hex-board/v1/{"gameId":"game"}');
});

baseIt.effect("the handler unit carries decoded params and the unit key stays encoded", () =>
  Effect.gen(function* () {
    class numbered extends Streamsy.json<numbered>()("declaration.test/units", "units/:id", {
      params: { id: Schema.FiniteFromString },
      schema: Schema.String,
    }) {}

    const seen: globalThis.Array<{ readonly id: number; readonly key: string }> = [];

    const declared = Projection.process({
      commit: Commit.atLeastOnce,
      id: "units",
      params: { id: Schema.FiniteFromString },
      inputs: { numbered },
      process: (_batch, unit) =>
        Effect.sync(() => seen.push({ id: unit.params.id, key: unit.key })),
    });

    const bound = declared.at({ id: 7 });
    const host = FamilyFixture.withFamilies(memoryHost(), numbered);

    const run = Effect.gen(function* () {
      yield* Streams.create(bound.inputs.numbered);
      yield* Streams.append(bound.inputs.numbered, ["a"]);
      yield* Projection.run(bound);
    });

    const services = yield* Layer.build(host);
    yield* run.pipe(Effect.provideContext(services));
    expect(Array.map(seen, ({ id }) => id)).toEqual([7]);
    // The key is a list of encoded parts; its params part holds the string "7".
    expect(
      yield* Schema.decodeEffect(Schema.Array(Schema.String).pipe(Schema.fromJsonString))(
        seen[0]?.key ?? "[]",
      ),
    ).toContain(
      yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Struct({ id: Schema.String })))({
        id: "7",
      }),
    );
  }),
);

test("number parameters encode to strings and parse back", () => {
  class numbered extends Streamsy.json<numbered>()("declaration.test/numbered", "numbered/:id", {
    params: { id: Schema.FiniteFromString },
    schema: Schema.String,
  }) {}

  const declared = Projection.process({
    commit: Commit.transaction,
    id: "numbered",
    params: { id: Schema.FiniteFromString },
    inputs: { numbered },
    process: () => Effect.void,
  });

  expect(declared.at({ id: 42 }).params).toEqual({ id: "42" });
  expect(Option.getOrThrow(declared.parse("numbered/42"))).toEqual({ id: 42 });
  expect(() => declared.at({ id: Number.NaN })).toThrow(
    "Cannot encode projection numbered parameter id",
  );
});

test("resolve binds params or fails with InvalidStreamParams", () => {
  const declared = Projection.process({
    commit: Commit.transaction,
    id: "resolve",
    params: { workspaceId: Schema.String },
    inputs: { facts },
    process: () => Effect.void,
  });

  expect(Effect.runSync(declared.resolve({ workspaceId: "w" })).params).toEqual({
    workspaceId: "w",
  });
  expect(Effect.runSync(Effect.flip(declared.resolve({ workspaceId: "a/b" })))).toMatchObject({
    _tag: "InvalidStreamParams",
    stream: "facts/:workspaceId",
    parameter: "workspaceId",
  });
  expect(() => declared.at({ workspaceId: "a/b" })).toThrow(RangeError);
});

class stringId extends Streamsy.json<stringId>()("declaration.test/stringId", "string-id/:id", {
  params: { id: Schema.String },
  schema: Schema.String,
}) {}

Projection.process({
  commit: Commit.transaction,
  id: "incompatible-codec",
  params: { id: Schema.FiniteFromString },
  // @ts-expect-error the stream's decoded parameter must be assignable to the projection parameter
  inputs: { stringId },
  process: () => Effect.void,
});

class literalId extends Streamsy.json<literalId>()("declaration.test/literalId", "literal-id/:id", {
  params: { id: Schema.Literal("a") },
  schema: Schema.String,
}) {}

Projection.process({
  commit: Commit.transaction,
  id: "narrow-route-codec",
  params: { id: Schema.String },
  // @ts-expect-error the projection parameter must also be assignable to the stream's decoded parameter
  inputs: { literalId },
  process: () => Effect.void,
});

class wrong extends Streamsy.json<wrong>()("declaration.test/wrong", "wrong/:projectId", {
  params: { projectId: Schema.String },
  schema: Schema.String,
}) {}

Projection.process({
  commit: Commit.transaction,
  id: "invalid",
  params: { workspaceId: Schema.String },
  // @ts-expect-error a stream cannot require a parameter absent from the projection
  inputs: { wrong },
  process: () => Effect.void,
});

test("StateTable.define rejects the removed accepted option", () => {
  const options = { accepted: Frontier };
  const table = StateTable.define(Frontier);

  // @ts-expect-error accepted was removed; use frontier.
  expect(() => StateTable.define(Frontier, options)).toThrow(
    new RangeError(`Projection ${table.id}: accepted was removed. Use frontier: in its place.`),
  );
});
