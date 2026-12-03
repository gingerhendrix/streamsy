import { memoryHost } from "../support/memory-host.ts";
import { BunStorage } from "@streamsy/storage/bun";
import { Protocol } from "@streamsy/core/protocol";
import { Context, Effect, Layer, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { Streamsy, type StorageOwner } from "@streamsy/core";
import { CheckpointStore, Projection } from "@streamsy/projection";

class Extra extends Context.Service<Extra, {}>()("write-path-types/Extra") {}

class Input extends Streamsy.json<Input>()("write-path-types/Input", "write-path-types/input", {
  schema: Schema.Finite,
}) {}

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

const process = Projection.process({
  transaction: true,
  id: "types",
  inputs: { input: Input },
  process: Projection.each(() =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* Extra;
      yield* sql.unsafe("SELECT 1");
    }),
  ),
}).singleton;

const run = Projection.run(process);

const folded = Projection.fold({
  id: "fold",
  inputs: { input: Input },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (state, { item }) => state + item,
}).singleton;

const foldRun = Projection.run(folded);

const foldRead = Projection.saved(folded);

const foldForget = Projection.forget(folded);

export type Checks = [
  Assert<Same<Effect.Services<typeof run>, Input | Extra | SqlClient.SqlClient | StorageOwner>>,
  Assert<Same<Effect.Services<typeof foldRun>, Input | CheckpointStore>>,
  Assert<Same<Effect.Services<typeof foldRead>, CheckpointStore>>,
  Assert<Same<Effect.Services<typeof foldForget>, CheckpointStore>>,
];

// oxlint-disable effecttsgo/missing-effect-context -- These negative assignments prove the host and result requirements remain visible.
// @ts-expect-error a host without StorageOwner cannot execute transactional work
const noTransaction: Effect.Effect<
  unknown,
  Effect.Error<typeof run>,
  Input | Extra | CheckpointStore
> = run;

// @ts-expect-error the handler still requires Extra
const noExtra: Effect.Effect<
  unknown,
  Effect.Error<typeof run>,
  Input | SqlClient.SqlClient | StorageOwner
> = run;

void noTransaction;

void noExtra;
// oxlint-enable effecttsgo/missing-effect-context

const hostProcess = Projection.process({
  id: "sql-host-required",
  inputs: { input: Input },
  transaction: true,
  process: () => Effect.asVoid(SqlClient.SqlClient),
}).singleton;

const memoryGraph = memoryHost();

const memoryRun = Effect.gen(function* () {
  return yield* Projection.run(hostProcess).pipe(
    Effect.provideContext(
      yield* Layer.build(
        Protocol.bind(memoryGraph, Streamsy.group(Input)).pipe(Layer.provideMerge(memoryGraph)),
      ),
    ),
  );
}).pipe(Effect.scoped);

const sqlHost = Layer.merge(
  Protocol.bind(memoryGraph, Streamsy.group(Input)),
  CheckpointStore.layer.pipe(
    Layer.provideMerge(BunStorage.layer(Streamsy.group(), { client: { filename: ":memory:" } })),
  ),
);

const sqlRun = Effect.gen(function* () {
  return yield* Projection.run(hostProcess).pipe(
    Effect.provideContext(yield* Layer.build(sqlHost)),
  );
}).pipe(Effect.scoped);

// oxlint-disable effecttsgo/missing-effect-context -- Proves that the memory fixture cannot satisfy the SQL handler.
// @ts-expect-error A memory host cannot supply SqlClient
const runnableOnMemory: Effect.Effect<unknown, Effect.Error<typeof memoryRun>> = memoryRun;

// oxlint-enable effecttsgo/missing-effect-context
const runnableOnSql: Effect.Effect<unknown, Effect.Error<typeof sqlRun>> = sqlRun;

void runnableOnMemory;

void runnableOnSql;

export type HostChecks = [
  Assert<Same<Effect.Services<typeof memoryRun>, SqlClient.SqlClient>>,
  Assert<Same<Effect.Services<typeof sqlRun>, never>>,
];
