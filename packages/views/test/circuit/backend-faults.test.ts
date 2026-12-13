/* oxlint-disable effecttsgo/strict-effect-provide -- The test provides its complete memory host. */
import { expect, it } from "@effect/vitest";
import { DurableState, StorageOwner } from "@streamsy/core";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { Effect, Option } from "effect";
import { SqlClient } from "effect/sql";
import { currentBackend } from "../../src/owner-backend.ts";
import { memoryHost } from "../support/memory.ts";
import { host } from "./support/host.ts";
import { layoutBinding, layoutGroup, layoutNamespace } from "./support/layout.ts";
import { Shop, circuit } from "./support/shop.ts";

it.live("a memory circuit host shares an owner for operator state and checkpoints", () =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const owner = yield* StorageOwner;
    const backend = yield* currentBackend;
    const state = backend.circuit(layoutNamespace);
    const sql = yield* Effect.serviceOption(SqlClient.SqlClient);
    expect(sql).toEqual(Option.none());

    expect((yield* store.load(layoutBinding)).token).toBe("0");
    expect(
      yield* owner
        .withTransaction(state.save("plan").pipe(Effect.andThen(Effect.fail("abort"))))
        .pipe(Effect.flip),
    ).toBe("abort");
    expect(yield* owner.withTransaction(state.load)).toBeUndefined();
    yield* owner.withTransaction(state.save("plan"));
    expect(yield* owner.withTransaction(state.load)).toBe("plan");
    // Every read of the owner's backend gives the same store.
    expect(yield* currentBackend).toBe(backend);
  }).pipe(Effect.provide(memoryHost(layoutGroup))),
);

it.live("a circuit on Bun SQLite without View.migrate names View.migrate", () =>
  Effect.gen(function* () {
    const params = { shop: "unmigrated" };
    const source = (yield* Shop).at(params);
    yield* source.create();
    yield* source.append(
      DurableState.changes(Shop, [
        DurableState.upsert("customer", { customerId: "c", name: "C", tier: "gold" }),
      ]),
    );

    const fault = yield* Projection.run(circuit().at(params), { limit: 1 }).pipe(Effect.flip);
    expect(fault).toMatchObject({
      _tag: "ProjectionFault",
      phase: "handler",
      reason: { _tag: "StorageFault", operation: "views.circuit" },
      message: expect.stringContaining("View.migrate"),
    });
    expect(fault.isRetryable).toBe(false);
  }).pipe(Effect.provide(host)),
);
