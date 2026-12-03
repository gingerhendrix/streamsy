import { describe, expect, it } from "@effect/vitest";
import { DurableState, Streamsy, ZERO_OFFSET, StorageOwner } from "@streamsy/core";
import { Projection, ProjectionFault } from "@streamsy/projection";
import {
  Array,
  Context,
  Deferred,
  Effect,
  Fiber,
  Layer,
  Order as EffectOrder,
  Record,
  Result,
  Schedule,
  Schema,
} from "effect";
import { SqlClient, Statement } from "effect/sql";
import { forkWaiting, sqlDialects } from "../../../storage/test/dialects/support.ts";
import { View } from "../../src/index.ts";
import { keyExpression } from "../../src/expression.ts";
import { compilePlan } from "../../src/relation.ts";
import { canonicalJson } from "../../src/runtime/key.ts";
import { circuit, group, Order, orders, Results, Shop, views } from "../circuit/support/shop.ts";
import { fixtureDatabase, hostAt } from "../support/backends.ts";
import { fullRecompute } from "../support/full-recompute.ts";
import { migrateBackend } from "../../src/sql/backend.ts";

const mysql = sqlDialects.mysql;

class Routed extends Streamsy.state<Routed>()(
  "ViewsTest/FirstUnit",
  "first-unit/:shop/:customerId/g/:generation",
  {
    params: {
      ...Shop.paramCodecs,
      customerId: Schema.String,
      generation: Schema.FiniteFromString,
    },
    collections: { order: { schema: Order, key: "orderId" } },
  },
) {}

const routedView = View.circuit({
  id: "mysql-first-unit",
  params: Shop.paramCodecs,
  output: Projection.perGeneration(Routed, "generation", { routeBy: ["customerId"] }),
  views: {
    order: View.routed(orders, {
      by: (row) => ({ customerId: row.customerId }),
      row: (row) => row,
    }),
  },
});

const routedGroup = Streamsy.group(Shop, Routed);

const raceParams = { shop: "race" };

const sideParams = { shop: "side" };

const sideCircuit = View.circuit({
  id: "mysql-side-circuit",
  params: Shop.paramCodecs,
  output: Projection.perGeneration(Results, "generation"),
  views,
}).at(sideParams);

const order = (orderId: string, total: number) => ({ orderId, customerId: "c", total });

const firstCustomer = { customerId: "c", name: "First Customer", tier: "gold" };

const secondCustomer = { customerId: "d", name: "Second Customer", tier: "gold" };

const plans = Array.map(
  Record.toEntries(views),
  ([name, relation]) =>
    [
      name,
      compilePlan(name, {
        kind: "key",
        input: relation.expression,
        key: keyExpression(Results.collections[name].key),
      }),
    ] as const,
);

const checkCircuit = (params: typeof raceParams, rows: ReadonlyArray<typeof Order.Type>) =>
  Results.use((output) =>
    Effect.gen(function* () {
      const { items } = yield* output.at({ ...params, generation: 1 }).collect();
      const actual = DurableState.materialize(DurableState.materialized(Results), items);

      const sources = {
        [canonicalJson([Shop.key, "order"])]: Array.map(rows, (row) => ({
          key: row.orderId,
          row,
        })),
        [canonicalJson([Shop.key, "customer"])]: [
          { key: firstCustomer.customerId, row: firstCustomer },
          { key: secondCustomer.customerId, row: secondCustomer },
        ],
      };

      for (const [name, plan] of plans) {
        const expected = fullRecompute({ plan, sources }, true);
        const actualRows = Array.map([...actual.rows[name].values()], canonicalJson);
        const expectedRows = Array.map(expected.rows, ({ row }) => canonicalJson(row));
        expect(Array.sort(actualRows, EffectOrder.String), name).toEqual(
          Array.sort(expectedRows, EffectOrder.String),
        );
      }
    }),
  );

const append = (row: typeof Order.Type) =>
  Shop.use((input) =>
    input.at(raceParams).append(DurableState.changes(Shop, [DurableState.upsert("order", row)])),
  );

const twoHosts = <const Keys extends readonly Streamsy.Any[]>(
  streams: Streamsy.Group<Keys>,
  readLimit: number,
) =>
  Effect.gen(function* () {
    const url = yield* fixtureDatabase(mysql);
    const left = yield* Layer.build(hostAt(mysql, streams, url, { readLimit, maxConnections: 1 }));
    const right = yield* Layer.build(hostAt(mysql, streams, url, { readLimit, maxConnections: 1 }));
    yield* migrateBackend(Context.get(left, SqlClient.SqlClient));

    return [left, right] as const;
  });

const retryProjection = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.retry({
      times: 8,
      schedule: Schedule.spaced("10 millis"),
      while: (error) => Schema.is(ProjectionFault)(error) && error.isRetryable,
    }),
  );

describe.skipIf(mysql.url === undefined)("MySQL Views concurrency", () => {
  it.live(
    "converges after racing the first unit of one binding from two pools",
    () =>
      Effect.gen(function* () {
        const [left, right] = yield* twoHosts(routedGroup, 200);
        const input = Context.get(left, Shop);
        yield* input.at(raceParams).create();
        const row = order("a", 1);
        yield* append(row).pipe(Effect.provide(left));
        const both = yield* Deferred.make<void>();
        let arrivals = 0;
        const binding = routedView.at(raceParams);
        const run = Projection.run(binding, { limit: 1 });

        const results = yield* Effect.forEach(
          [left, right],
          (host) =>
            run.pipe(
              Effect.provide(host),
              Effect.provideService(Statement.CurrentTransformer, (statement) => {
                if (!statement.compile()[0].startsWith("INSERT INTO streamsy_view_circuits"))
                  return Effect.succeed(statement);

                arrivals++;

                return (
                  arrivals === 2 ? Deferred.succeed(both, undefined) : Deferred.await(both)
                ).pipe(Effect.as(statement));
              }),
              Effect.result,
            ),
          { concurrency: 2 },
        );

        expect(arrivals).toBe(2);
        expect(
          Array.flatMap(results, (result) =>
            Result.isSuccess(result) ? [result.success.units] : [],
          ),
        ).toEqual([1]);

        for (const [index, result] of results.entries()) {
          if (Result.isSuccess(result)) continue;
          // The loser's plan hash insert hits the winner's row, which is a second writer.
          expect(result.failure).toMatchObject({
            phase: "checkpoint",
            reason: { _tag: "TokenConflict", cause: { reason: { _tag: "UniqueViolation" } } },
            isRetryable: true,
          });
          expect((yield* run.pipe(Effect.provide(index === 0 ? left : right))).units).toBe(0);
        }

        const { items } = yield* Context.get(left, Routed)
          .at({
            ...raceParams,
            customerId: row.customerId,
            generation: 1,
          })
          .collect();

        expect(
          DurableState.materialize(DurableState.materialized(Routed), items).rows.order,
        ).toEqual(new Map([[row.orderId, row]]));
      }),
    15_000,
  );

  it.live(
    "rejects a raced checkpoint in a unit that opens its own transaction",
    () =>
      Effect.gen(function* () {
        const [writer, reader] = yield* twoHosts(group, 1);
        const input = Context.get(writer, Shop);
        yield* input.at(raceParams).create();
        const binding = circuit().at(raceParams);
        const run = Projection.run(binding, { limit: 1 });

        yield* append(order("first", 1)).pipe(Effect.provide(writer));
        yield* run.pipe(Effect.provide(writer));
        yield* append(order("second", 2)).pipe(Effect.provide(writer));
        yield* append(order("third", 3)).pipe(Effect.provide(writer));

        const beforeLock = yield* Deferred.make<void>();
        const proceed = yield* Deferred.make<void>();

        const waiting = yield* run.pipe(
          Effect.provide(reader),
          Effect.provideService(Statement.CurrentTransformer, (statement) => {
            const [query] = statement.compile();

            const checkpointLock =
              query.startsWith("SELECT owner_value FROM streamsy_owner_records") &&
              query.endsWith(" FOR UPDATE");

            return checkpointLock
              ? Deferred.succeed(beforeLock, undefined).pipe(
                  Effect.andThen(Deferred.await(proceed)),
                  Effect.as(statement),
                )
              : Effect.succeed(statement);
          }),
          Effect.result,
          Effect.forkScoped,
        );

        yield* Deferred.await(beforeLock);
        expect((yield* run.pipe(Effect.provide(writer))).units).toBe(1);
        yield* Deferred.succeed(proceed, undefined);
        expect(yield* Fiber.join(waiting)).toMatchObject({
          _tag: "Failure",
          failure: { reason: { _tag: "TokenConflict" }, isRetryable: true },
        });
        expect((yield* run.pipe(Effect.provide(reader))).units).toBe(1);

        const { items } = yield* Context.get(writer, Results)
          .at({
            ...raceParams,
            generation: 1,
          })
          .collect();

        expect(
          DurableState.materialize(DurableState.materialized(Results), items).rows.customerTotals,
        ).toEqual(new Map([["c", { customerId: "c", orders: 3, revenue: 6, largest: 3 }]]));
      }),
    15_000,
  );

  for (const prior of ["an earlier read", "no earlier read", "another circuit"] as const) {
    it.live(
      `commits oracle results in a host transaction with ${prior}`,
      () =>
        Effect.gen(function* () {
          const [writer, reader] = yield* twoHosts(group, 1);
          const sql = Context.get(reader, SqlClient.SqlClient);
          const input = Context.get(writer, Shop);
          const boundary = Context.get(reader, StorageOwner);
          const binding = circuit().at(raceParams);
          const run = Projection.run(binding, { limit: 1 });
          const first = order("first", 1);
          const other = { orderId: "other", customerId: "d", total: 10 };
          const second = { ...order("second", 2), parentOrderId: "first" };
          const third = { ...order("third", 3), parentOrderId: "second" };

          yield* sql`SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ`;

          const seed = (params: typeof raceParams) =>
            input
              .at(params)
              .create()
              .pipe(
                Effect.andThen(
                  input
                    .at(params)
                    .append(
                      DurableState.changes(Shop, [
                        DurableState.upsert("order", first),
                        DurableState.upsert("order", other),
                        DurableState.upsert("customer", firstCustomer),
                        DurableState.upsert("customer", secondCustomer),
                      ]),
                    ),
                ),
              );

          yield* seed(raceParams);
          yield* Projection.run(binding).pipe(Effect.provide(writer));
          yield* append(second).pipe(Effect.provide(writer));
          yield* append(third).pipe(Effect.provide(writer));

          if (prior === "another circuit") yield* seed(sideParams);

          const aboutToReadCheckpoint = yield* Deferred.make<void>();
          const writerCommitted = yield* Deferred.make<void>();
          const runWriter = yield* forkWaiting(run.pipe(Effect.provide(writer)));

          const pending = yield* boundary
            .withTransaction(
              Effect.gen(function* () {
                if (prior === "an earlier read")
                  yield* sql`SELECT value FROM streamsy_view_accumulators`;

                if (prior === "another circuit")
                  expect((yield* Projection.run(sideCircuit)).units).toBeGreaterThan(0);

                let paused = false;

                return yield* run.pipe(
                  Effect.provideService(Statement.CurrentTransformer, (statement) => {
                    const [query] = statement.compile();

                    if (
                      paused ||
                      !query.startsWith("SELECT owner_value FROM streamsy_owner_records")
                    )
                      return Effect.succeed(statement);

                    // Without a host read, let Projection's first checkpoint read establish the snapshot.
                    if (prior === "no earlier read" && !query.endsWith(" FOR UPDATE"))
                      return Effect.succeed(statement);

                    paused = true;

                    return Deferred.succeed(aboutToReadCheckpoint, undefined).pipe(
                      Effect.andThen(Deferred.await(writerCommitted)),
                      Effect.as(statement),
                    );
                  }),
                );
              }).pipe(Effect.provide(reader)),
            )
            .pipe(Effect.forkScoped);

          yield* Deferred.await(aboutToReadCheckpoint);
          expect((yield* runWriter).units).toBe(1);
          yield* Deferred.succeed(writerCommitted, undefined);
          expect((yield* Fiber.join(pending)).units).toBe(1);
          expect((yield* run.pipe(Effect.provide(writer))).units).toBe(0);

          yield* checkCircuit(raceParams, [first, second, third, other]).pipe(
            Effect.provide(writer),
          );

          if (prior === "another circuit")
            yield* checkCircuit(sideParams, [first, other]).pipe(Effect.provide(writer));
        }),
      15_000,
    );
  }

  it.live(
    "converges across new and populated snapshots and neighbouring lifecycle operations",
    () =>
      Effect.gen(function* () {
        const [left, right] = yield* twoHosts(routedGroup, 200);
        const input = Context.get(left, Shop);
        const output = Context.get(left, Routed);
        const bindings = Array.makeBy(8, (index) => ({ shop: `snapshot-${index}` }));

        const snapshot = (params: (typeof bindings)[number], row: ReturnType<typeof order>) =>
          input
            .at(params)
            .append(
              DurableState.changes(Shop, [
                DurableState.snapshotStart(),
                DurableState.upsert("order", row),
                DurableState.snapshotEnd(),
              ]),
            );

        const run = (params: (typeof bindings)[number], host: typeof left) =>
          Projection.run(routedView.at(params), { limit: 1 }).pipe(
            Effect.provide(host),
            retryProjection,
          );

        const check = (params: (typeof bindings)[number], row: ReturnType<typeof order>) =>
          Effect.gen(function* () {
            const { items } = yield* output
              .at({
                ...params,
                customerId: row.customerId,
                generation: 1,
              })
              .collect();

            expect(
              DurableState.materialize(DurableState.materialized(Routed), items).rows.order,
            ).toEqual(new Map([[row.orderId, row]]));
          });

        for (const params of bindings) yield* input.at(params).create();

        for (const row of [order("before", 1), order("after", 2)]) {
          for (const params of bindings) yield* snapshot(params, row);

          for (const pair of Array.chunksOf(bindings, 2)) {
            yield* Effect.forEach(
              pair,
              (params, index) => run(params, index === 0 ? left : right),
              { concurrency: 2 },
            );

            for (const params of pair) yield* check(params, row);
          }
        }

        const [retired, forgotten, neighbour] = bindings;
        const latest = order("last", 3);
        yield* snapshot(neighbour!, latest);
        yield* Effect.all(
          [
            Projection.retire(routedView, retired, { generation: 1 }).pipe(
              Effect.provide(left),
              retryProjection,
            ),
            run(neighbour!, right),
          ],
          { concurrency: 2 },
        );
        expect(
          yield* output
            .at({ ...retired, customerId: "c", generation: 1 })
            .head()
            .pipe(Effect.flip),
        ).toMatchObject({ _tag: "StreamNotFound" });
        yield* check(neighbour!, latest);

        const again = order("again", 4);
        yield* snapshot(neighbour!, again);
        yield* Effect.all(
          [
            Projection.forget(routedView.at(forgotten!)).pipe(
              Effect.provide(left),
              retryProjection,
            ),
            run(neighbour!, right),
          ],
          { concurrency: 2 },
        );

        const checkpoint = yield* Projection.saved(routedView.at(forgotten!)).pipe(
          Effect.provide(left),
        );

        expect(checkpoint.offsets).toEqual({ [Shop.key]: ZERO_OFFSET });
        yield* check(forgotten!, order("after", 2));
        yield* check(neighbour!, again);
      }),
    30_000,
  );
});
