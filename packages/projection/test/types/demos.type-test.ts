import { Array, Context, Effect, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { DurableState, Streamsy, type StorageOwner } from "@streamsy/core";
import { Projection, ProjectionFault } from "@streamsy/projection";

// The issue tracker and minimal declarations from the design spike, using the actual package API.
const params = { workspaceId: Schema.String };

class Events extends Streamsy.json<Events>()("demos/Events", "events/:workspaceId", {
  params,
  schema: Schema.Struct({ issueId: Schema.String }),
}) {}

class CatalogMismatch extends Schema.TaggedError<
  CatalogMismatch,
  { readonly brand: unique symbol }
>()("CatalogMismatch", {}) {}

class Catalog extends Context.Service<
  Catalog,
  { readonly check: (workspaceId: string) => Effect.Effect<void, CatalogMismatch> }
>()("demos/Catalog") {}

class Board extends Streamsy.state<Board>()("demos/Board", "board/:workspaceId", {
  params,
  collections: { board: { schema: Schema.Struct({ issueId: Schema.String }), key: "issueId" } },
}) {}

class Transitions extends Streamsy.json<Transitions>()(
  "demos/Transitions",
  "transitions/:workspaceId",
  { params, schema: Schema.String },
) {}

const tracker = Projection.mapAccumBatch({
  id: "issue-tracker",
  params,
  inputs: { events: Events },
  outputs: {
    board: Board,
    transitions: Transitions,
  },
  state: {
    schema: Schema.Struct({ workspaceId: Schema.String, count: Schema.Int }),
    initial: ({ workspaceId }) => ({ workspaceId, count: 0 }),
  },
  mapAccumBatch: (previous, batch) =>
    Effect.gen(function* () {
      yield* (yield* Catalog).check(previous.workspaceId);

      return [
        { ...previous, count: previous.count + batch.events.items.length },
        {
          board: Array.map(batch.events.items, (row) => DurableState.upsert("board", row)),
          transitions: Array.map(batch.events.items, (e) => e.issueId),
        },
      ] as const;
    }),
});

class Numbers extends Streamsy.json<Numbers>()("demos/Numbers", "numbers", {
  schema: Schema.Finite,
}) {}

class Doubled extends Streamsy.json<Doubled>()("demos/Doubled", "doubled", {
  schema: Schema.Finite,
}) {}

const outputs = { output: Doubled };

const minimal = Projection.emit({
  id: "doubled",
  inputs: { input: Numbers },
  outputs,
  transaction: true,
  emit: ({ item }) => ({ output: [item * 2] }),
});

const trackerRun = Projection.run(tracker.at({ workspaceId: "a" }));

const minimalRun = Projection.run(minimal.singleton);

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

export type Checks = [
  Assert<
    Same<
      Effect.Services<typeof minimalRun>,
      Numbers | Doubled | StorageOwner | Streamsy.Owned<Doubled>
    >
  >,
  Assert<Same<Effect.Error<typeof trackerRun>, CatalogMismatch | ProjectionFault>>,
];

// prepare runs outside the transaction's SQL context. Its SQL requirement must remain.
const prepared = Projection.process({
  id: "prepared-types",
  inputs: { input: Numbers },
  transaction: true,
  prepare: (_batch, unit) =>
    Effect.gen(function* () {
      yield* SqlClient.SqlClient;
      yield* (yield* Catalog).check(unit.idempotencyKey);

      return "prepared";
    }),
  process: (_batch, _unit, context) =>
    Effect.gen(function* () {
      const check: string = context.prepared;
      const sql = yield* SqlClient.SqlClient;
      yield* sql`SELECT ${check}`;
    }),
});

const preparedRun = Projection.run(prepared.singleton);

export type PreparedChecks = [
  Assert<
    Same<
      Effect.Services<typeof preparedRun>,
      Numbers | Catalog | SqlClient.SqlClient | StorageOwner
    >
  >,
];

const sqlFold = Projection.fold({
  id: "sql-fold",
  inputs: { input: Numbers },
  state: { schema: Schema.Finite, initial: 0 },
  transaction: true,
  fold: (previous, { item }) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`INSERT INTO totals (value) VALUES (${previous + item})`;

      return previous + item;
    }),
});

const sqlFoldRun = Projection.run(sqlFold.singleton);

export type SqlFoldChecks = [
  Assert<Same<Effect.Services<typeof sqlFoldRun>, Numbers | StorageOwner | SqlClient.SqlClient>>,
];
