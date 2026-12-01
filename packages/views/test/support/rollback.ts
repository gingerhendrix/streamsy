import { StorageFault, StorageOwner } from "@streamsy/core";
/* oxlint-disable effecttsgo/strict-effect-provide -- This probe replaces only the failing checkpoint write. */
import { expect, it } from "@effect/vitest";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { Effect } from "effect";
import { ViewBackend } from "../../src/index.ts";
import {
  editLayout,
  layoutBinding,
  layoutGroup,
  layoutNamespace,
  layoutOutput,
  runLayoutUnits,
} from "../circuit/support/layout.ts";
import { logicalDump } from "./layout-dump.ts";
import { circuitHost, type Fixture } from "./memory.ts";
import { currentOwner, currentRecords, withRecords } from "./owner-parts.ts";

const dump = logicalDump(layoutNamespace);

export function registerRollback(fixture: Fixture) {
  const host = circuitHost(fixture, layoutGroup);

  it.live(`${fixture.name} rolls back Views writes when settling a unit fails`, () =>
    Effect.gen(function* () {
      yield* runLayoutUnits;
      yield* editLayout;
      const checkpoint = yield* CheckpointStore;
      const before = yield* dump;
      const output = yield* layoutOutput;
      const token = yield* checkpoint.load(layoutBinding);

      const records = yield* currentRecords;

      const rejected = new StorageFault({
        operation: "records.conflict",
        message: "reject test checkpoint after the operator writes",
        isRetryable: true,
      });

      const duringSettle = dump.pipe(
        Effect.provideService(StorageOwner, yield* currentOwner),
        Effect.provideService(ViewBackend, yield* ViewBackend),
        Effect.orDie,
        Effect.tap((during) => Effect.sync(() => expect(during).not.toEqual(before))),
      );

      // Commit.transaction writes its checkpoint to the owner's records.
      const failure = yield* Projection.run(layoutBinding).pipe(
        withRecords({
          ...records,
          write: (key, value) =>
            key.startsWith('["streamsy.projection.v1"')
              ? duringSettle.pipe(Effect.andThen(Effect.fail(rejected)))
              : records.write(key, value),
        }),
        Effect.flip,
      );

      expect(failure).toMatchObject({
        phase: "checkpoint",
        reason: { _tag: "TokenConflict", cause: rejected },
      });
      expect(yield* dump).toEqual(before);
      expect(yield* checkpoint.load(layoutBinding)).toEqual(token);
      expect(yield* layoutOutput).toEqual(output);
      expect((yield* Projection.run(layoutBinding)).units).toBe(1);
      expect(yield* dump).not.toEqual(before);
    }).pipe(Effect.provide(host)),
  );

  it.live(`${fixture.name} rolls back a completed unit when its enclosing owner fails`, () =>
    Effect.gen(function* () {
      yield* runLayoutUnits;
      yield* editLayout;
      const boundary = yield* currentOwner;
      const before = yield* dump;
      const output = yield* layoutOutput;
      const checkpoint = yield* CheckpointStore;
      const token = yield* checkpoint.load(layoutBinding);
      const abort = "later owner failure";

      const outer = boundary.withTransaction(
        Effect.gen(function* () {
          expect((yield* Projection.run(layoutBinding)).units).toBe(1);
          expect(yield* dump).not.toEqual(before);
          expect(yield* checkpoint.load(layoutBinding)).not.toEqual(token);
          expect(yield* layoutOutput).not.toEqual(output);

          return yield* Effect.fail(abort);
        }),
      );

      expect(yield* outer.pipe(Effect.flip)).toBe(abort);
      expect(yield* dump).toEqual(before);
      expect(yield* checkpoint.load(layoutBinding)).toEqual(token);
      expect(yield* layoutOutput).toEqual(output);
    }).pipe(Effect.provide(host)),
  );
}
