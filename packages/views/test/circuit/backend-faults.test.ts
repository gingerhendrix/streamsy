/* oxlint-disable effecttsgo/strict-effect-provide -- The test provides its complete memory host. */
import { expect, it } from "@effect/vitest";
import { StorageOwner } from "@streamsy/core";
import { CheckpointStore } from "@streamsy/projection";
import { Effect, Option } from "effect";
import { SqlClient } from "effect/sql";
import { currentBackend } from "../../src/owner-backend.ts";
import { memoryHost } from "../support/memory.ts";
import { layoutBinding, layoutGroup, layoutNamespace } from "./support/layout.ts";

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
