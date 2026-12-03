import { Effect, Schema, SubscriptionRef } from "effect";
import { expect, it } from "vitest";
import { Entry } from "../src/circuit.ts";
import { Failure } from "../src/failure.ts";
import type { QueryCircuit } from "../src/query.ts";

// Views keeps a defect in a local circuit call a defect. Sync catches it for the one query,
// as it catches ViewClosed and ViewDataFault, so the engine and the other queries keep running.

const bug = new Error("operator bug");

type EntryState =
  ConstructorParameters<typeof Entry>[5] extends SubscriptionRef.SubscriptionRef<infer S>
    ? S
    : never;

const entry = (open: () => Effect.Effect<QueryCircuit<unknown>>) =>
  Effect.map(
    SubscriptionRef.make<EntryState>(undefined),
    (updates) => new Entry("q1", { name: "q" }, {}, new Map(), open, updates),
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
      expect(Schema.is(Failure)(opening.failure)).toBe(true);
      expect(opening.failure).toMatchObject({
        reason: "Query q1 failed in its local circuit",
        cause: bug,
      });
    }),
  ));

it("a defect in apply or close fails only the query", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const opened = yield* entry(() => Effect.succeed(circuit));
      yield* opened.open();
      expect(opened.failure).toBeUndefined();
      expect(yield* opened.apply([])).toEqual([]);
      expect(opened.failure).toMatchObject({
        reason: "Query q1 failed in its local circuit",
        cause: bug,
      });
    }),
  ));
