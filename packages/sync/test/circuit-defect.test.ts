import { ViewClosed, ViewDataFault } from "@streamsy/views";
import { Cause, Effect, SubscriptionRef } from "effect";
import { expect, it } from "vitest";
import { Entry } from "../src/circuit.ts";
import { SyncClosed } from "../src/errors.ts";
import type { QueryCircuit } from "../src/query.ts";

// Views keeps a defect in a local circuit call a defect. Sync keeps it a defect in the one
// query's results, so the engine and the other queries keep running.

const bug = new Error("operator bug");

type EntryState =
  ConstructorParameters<typeof Entry>[5] extends SubscriptionRef.SubscriptionRef<infer S>
    ? S
    : never;

const entry = (
  open: () => Effect.Effect<QueryCircuit<unknown>, ViewClosed | ViewDataFault>,
  closing = false,
) =>
  Effect.map(
    SubscriptionRef.make<EntryState>(undefined),
    (updates) => new Entry("q1", { name: "q" }, {}, new Map(), open, updates, () => closing),
  );

const circuit: QueryCircuit<unknown> = {
  seeded: [],
  rows: () => ({}),
  apply: () => Effect.die(bug),
  close: Effect.die(bug),
};

it("a defect in open fails only the query", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const opening = yield* entry(() => Effect.die(bug));
      const seeded = yield* opening.open();
      expect(seeded).toEqual({ rows: 0, outputs: 0 });
      expect(opening.failure).toEqual(Cause.die(bug));
    }),
  ));

it("a defect in apply or close fails only the query", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const opened = yield* entry(() => Effect.succeed(circuit));
      yield* opened.open();
      expect(opened.failure).toBeUndefined();
      expect(yield* opened.apply([])).toEqual([]);
      expect(opened.failure).toEqual(Cause.die(bug));
    }),
  ));

const closedView = new ViewClosed({ id: "q1" });

it("ViewClosed is SyncClosed while the engine closes, and a defect otherwise", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const live = yield* entry(() => Effect.fail(closedView));
      yield* live.open();
      expect(live.failure).toEqual(Cause.die(closedView));

      const closing = yield* entry(() => Effect.fail(closedView), true);
      yield* closing.open();
      expect(closing.failure).toEqual(Cause.fail(new SyncClosed()));
    }),
  ));
