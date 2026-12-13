import { StorageFault } from "@streamsy/core";
import { layer } from "@effect/vitest";
import { expect } from "vitest";
import {
  Array,
  Clock,
  Effect,
  Exit,
  Layer,
  Option,
  Random,
  Record,
  Schedule,
  Schema,
  Scope,
  Stream,
} from "effect";
import { TestClock } from "effect/testing";
import {
  NonRetryable,
  Projection,
  ProjectionWakeup,
  ProjectionFault,
  OutputRejected,
} from "@streamsy/projection";
import { Source, NumericSource, host } from "./support/registry.ts";
import { eventually } from "./support/eventually.ts";
import { bindingDelay } from "../src/binding-retry.ts";
import { deferDelay } from "../src/runner.ts";
import { currentMarks } from "./support/owner-parts.ts";
import { tapLoad } from "./support/tap-load.ts";
import { fixedRandom } from "./support/no-jitter.ts";

/** A handler error that says it cannot succeed, without the `NonRetryable` marker. */
class FlaggedRejection extends Schema.TaggedError<
  FlaggedRejection,
  { readonly brand: unique symbol }
>()("FlaggedRejection", {
  message: Schema.String,
}) {
  readonly isRetryable = false;
}

interface AttemptLog {
  readonly [id: string]: number[];
}

/** The default delays after 1, 2, 3, 12, 13 and 40 failures, with a fixed random source. */
const delays = (random: number) =>
  Effect.forEach([1, 2, 3, 12, 13, 40], (attempts) => bindingDelay(undefined, attempts)).pipe(
    Effect.provideService(Random.Random, fixedRandom(random)),
  );

layer(Projection.Registry.layer.pipe(Layer.provideMerge(host)))((it) => {
  it.effect("fresh default schedule replay exactly preserves exponential delays and the cap", () =>
    Effect.gen(function* () {
      // The host's random source gives a jitter factor of exactly 1.
      for (let attempts = 1; attempts <= 16; attempts += 1)
        expect(yield* bindingDelay(undefined, attempts)).toEqual(Option.some(deferDelay(attempts)));
    }),
  );

  it.effect(
    "the default schedule jitters each delay between 0.8 and 1.2 times, capped at 1 hour",
    () =>
      Effect.gen(function* () {
        // Without jitter the delays are 1 s, 2 s, 4 s, 2,048 s and then the 1 hour cap.
        expect(yield* delays(0)).toEqual(
          Array.map([800, 1_600, 3_200, 1_638_400, 2_880_000, 2_880_000], Option.some),
        );
        expect(yield* delays(1)).toEqual(
          Array.map([1_200, 2_400, 4_800, 2_457_600, 3_600_000, 3_600_000], Option.some),
        );
      }),
  );

  it.effect("a failed binding is due after the jittered default delay", () =>
    Effect.gen(function* () {
      const declaration = Projection.process({
        id: "jittered-default",
        params: { id: Schema.String },
        inputs: { source: Source },
        process: () => Effect.fail("offline"),
      });

      const source = yield* Source;
      yield* source.at({ id: "a" }).create();
      yield* source.at({ id: "a" }).append(["one"]);
      const registry = yield* Projection.Registry;
      const start = yield* Clock.currentTimeMillis;
      yield* Layer.build(Projection.attach(declaration));
      yield* registry.schedule(declaration.at({ id: "a" }));

      const [row] = yield* eventually(registry.failed(declaration), (rows) => rows.length > 0);
      expect(row).toMatchObject({ attempts: 1, dueAt: Option.some(start + 800) });
    }).pipe(Effect.provideService(Random.Random, fixedRandom(0))),
  );

  it.effect("both attach calls reject a legacy retry key in an options variable", () =>
    Effect.sync(() => {
      const declaration = Projection.process({
        id: "legacy-retry",
        params: { id: Schema.String },
        inputs: { source: Source },
        process: () => Effect.void,
      });

      const options = { durable: true, retry: Schedule.spaced("1 second") };

      for (const attach of [Projection.attach, ProjectionWakeup.attach]) {
        expect(() => attach(declaration, options)).toThrow(RangeError);
        expect(() => attach(declaration, options)).toThrow("passRetry");
      }
    }),
  );

  it.effect("a declaration rejects the 0.17 retry field from an unchecked caller", () =>
    Effect.sync(() => {
      const definition = {
        id: "legacy-binding-retry",
        inputs: { source: Source },
        retry: { maxAttempts: 1 },
        process: () => Effect.void,
      };

      // @ts-expect-error retry was renamed to bindingRetry
      expect(() => Projection.process(definition)).toThrow(
        "Projection legacy-binding-retry: retry was renamed to bindingRetry.",
      );
    }),
  );

  const handlerStops = {
    flag: () => new FlaggedRejection({ message: "flagged" }),
    marker: () => ({ _tag: "MarkedRejection", message: "marked", [NonRetryable]: true }),
  };

  for (const [form, error] of Record.toEntries(handlerStops)) {
    for (const durable of [false, true]) {
      it.effect(
        `a handler error stopped by its ${form} stops the binding on the first attempt (durable=${durable})`,
        () =>
          Effect.gen(function* () {
            yield* TestClock.setTime(0);
            let calls = 0;

            const declaration = Projection.process({
              id: `handler-stop-${form}-${durable}`,
              params: { id: Schema.String },
              inputs: { source: Source },
              bindingRetry: { onExhausted: () => Effect.die("a handler stop must not exhaust") },
              process: () =>
                Effect.suspend(() => {
                  calls += 1;

                  return Effect.fail(error());
                }),
            });

            const source = yield* Source;
            yield* source.at({ id: form }).create();
            yield* source.at({ id: form }).append(["one"]);
            yield* Layer.build(Projection.attach(declaration, { durable }));
            const registry = yield* Projection.Registry;
            const events = yield* Stream.toPull(registry.events);
            yield* registry.schedule(declaration.at({ id: form }));

            const [row] = yield* eventually(registry.failed(declaration), (rows) =>
              Array.some(rows, (failed) => failed.stopped),
            );

            expect(row).toMatchObject({
              attempts: 1,
              stopped: true,
              exhausted: false,
              dueAt: Option.none(),
              failure: Option.some({
                isRetryable: false,
                reason: Option.some("NonRetryableHandler"),
              }),
            });
            expect((yield* events)[0]).toMatchObject({
              _tag: "Failed",
              stopped: true,
              failure: { isRetryable: false },
            });

            yield* TestClock.adjust(3_600_000);
            yield* Effect.yieldNow;
            expect(calls).toBe(1);
          }),
      );
    }
  }

  for (const alarm of [false, true]) {
    for (const durable of [false, true]) {
      it.effect(
        `binding budgets, attempt context and commit bursts (alarm=${alarm}, durable=${durable})`,
        () =>
          Effect.gen(function* () {
            yield* TestClock.setTime(0);
            const id = `budget-${alarm}-${durable}`;
            const calls: AttemptLog = { a: [], b: [] };
            const hooks: string[] = [];
            let healthy = false;

            const declaration = Projection.process({
              id,
              params: { id: Schema.String },
              inputs: { source: Source },
              bindingRetry: {
                schedule: Schedule.exponential("5 seconds"),
                maxAttempts: 3,
                onExhausted: (unit, failure) =>
                  Effect.sync(() => {
                    expect(failure.isRetryable).toBe(true);
                    hooks.push(unit.params.id);
                  }),
              },
              process: (_, unit, context) =>
                Effect.suspend(() => {
                  calls[unit.params.id]!.push(context.attempt);

                  return healthy ? Effect.void : Effect.fail("offline");
                }),
            });

            const source = yield* Source;

            for (const key of ["a", "b"]) {
              yield* source.at({ id: key }).create();
              yield* source.at({ id: key }).append(["one"]);
            }

            const wakeup = alarm
              ? yield* ProjectionWakeup.attach(declaration, { durable })
              : undefined;

            if (!alarm) yield* Layer.build(Projection.attach(declaration, { durable }));
            const registry = yield* Projection.Registry;
            const rows = registry.failed(declaration);
            const drain = wakeup?.run ?? Effect.void;

            const waitFor = (a: number, b: number) =>
              eventually(
                rows,
                (failed) =>
                  Option.getOrUndefined(Array.findFirst(failed, (row) => row.params.id === "a"))
                    ?.attempts === a &&
                  Option.getOrUndefined(Array.findFirst(failed, (row) => row.params.id === "b"))
                    ?.attempts === b,
              );

            for (const key of ["a", "b"]) yield* registry.schedule(declaration.at({ id: key }));
            yield* drain;
            expect(yield* waitFor(1, 1)).toHaveLength(2);

            for (let n = 0; n < 10; n += 1) {
              yield* source.at({ id: "a" }).append([`burst-${n}`]);
              yield* drain;
              yield* Effect.yieldNow;
              expect(Array.map(yield* rows, (row) => row.attempts)).toEqual([1, 1]);
              expect(Array.map(yield* rows, (row) => row.dueAt)).toEqual([
                Option.some(5_000),
                Option.some(5_000),
              ]);
            }

            yield* TestClock.adjust(5_000);
            yield* drain;
            expect(Array.map(yield* waitFor(2, 2), (row) => row.dueAt)).toEqual([
              Option.some(15_000),
              Option.some(15_000),
            ]);
            // Exhaust just one binding; its neighbour keeps its own budget and deadline.
            expect(yield* registry.retry(declaration.at({ id: "a" }))).toBe(1);
            yield* drain;
            const oneStopped = yield* waitFor(3, 2);
            expect(
              Option.getOrUndefined(Array.findFirst(oneStopped, (row) => row.params.id === "a")),
            ).toMatchObject({ stopped: true, exhausted: true, dueAt: Option.none() });
            expect(
              Option.getOrUndefined(Array.findFirst(oneStopped, (row) => row.params.id === "b")),
            ).toMatchObject({ stopped: false, exhausted: false, dueAt: Option.some(15_000) });
            expect(hooks).toEqual(["a"]);
            yield* TestClock.adjust(10_000);
            yield* drain;
            expect(Array.every(yield* waitFor(3, 3), (row) => row.stopped && row.exhausted)).toBe(
              true,
            );
            expect(hooks).toEqual(["a", "b"]);
            expect(calls).toEqual({ a: [1, 2, 3], b: [1, 2, 3] });
            expect(yield* registry.retry(declaration.at({ id: "a" }))).toBe(1);
            yield* drain;
            expect(
              Option.getOrUndefined(
                Array.findFirst(yield* waitFor(4, 3), (row) => row.params.id === "a"),
              ),
            ).toMatchObject({ stopped: true, exhausted: true });
            yield* TestClock.adjust(60_000);
            yield* drain;
            expect(calls).toEqual({ a: [1, 2, 3, 4], b: [1, 2, 3] });
            healthy = true;
            yield* registry.retry(declaration.at({ id: "a" }));
            yield* drain;
            expect(yield* eventually(rows, (failed) => failed.length === 1)).toHaveLength(1);
            expect(calls.a![4]).toBe(5);
            expect(Array.every(calls.a!.slice(5), (attempt) => attempt === 5)).toBe(true);
          }),
      );
    }

    it.effect(
      `custom stored deadline survives restart without stepping the policy (alarm=${alarm})`,
      () =>
        Effect.gen(function* () {
          yield* TestClock.setTime(0);
          let steps = 0;

          const declaration = Projection.process({
            id: `restart-binding-policy-${alarm}`,
            params: { id: Schema.String },
            inputs: { source: Source },
            bindingRetry: {
              schedule: Schedule.spaced("7 seconds").pipe(
                Schedule.modifyDelay(({ duration }) =>
                  Effect.sync(() => {
                    steps += 1;

                    return duration;
                  }),
                ),
              ),
            },
            process: () => Effect.fail("offline"),
          });

          const source = yield* Source;
          yield* source.at({ id: "a" }).create();
          yield* source.at({ id: "a" }).append(["one"]);
          const registry = yield* Projection.Registry;
          const first = yield* Scope.make();

          const wakeup = alarm
            ? yield* ProjectionWakeup.attach(declaration).pipe(Scope.provide(first))
            : undefined;

          if (!alarm)
            yield* Layer.build(Projection.attach(declaration, { durable: true })).pipe(
              Scope.provide(first),
            );
          yield* registry.schedule(declaration.at({ id: "a" }));

          if (wakeup) yield* wakeup.run;
          expect(
            (yield* eventually(registry.failed(declaration), (rows) => rows[0]?.attempts === 1))[0]
              ?.dueAt,
          ).toEqual(Option.some(7_000));
          yield* Scope.close(first, Exit.void);
          yield* TestClock.adjust(1_000);
          const second = alarm ? yield* ProjectionWakeup.attach(declaration) : undefined;

          if (!alarm) yield* Layer.build(Projection.attach(declaration, { durable: true }));

          if (second) {
            expect(yield* second.next).toEqual(Option.some(7_000));
            yield* second.run;
          }

          expect((yield* registry.failed(declaration))[0]?.dueAt).toEqual(Option.some(7_000));
          expect(steps).toBe(1);
        }),
    );

    for (const fault of ["handler", "before-unit", "non-retryable"] as const) {
      it.effect(`exhaustion hook rules for ${fault} (alarm=${alarm})`, () =>
        Effect.gen(function* () {
          let hooks = 0;
          let seenId: number | undefined;

          const declaration = Projection.process({
            id: `hook-${fault}-${alarm}`,
            params: { id: Schema.FiniteFromString },
            inputs: { source: NumericSource },
            bindingRetry: {
              maxAttempts: 1,
              onExhausted: (unit) =>
                Effect.suspend(() => {
                  hooks += 1;
                  seenId = unit.params.id;

                  return Effect.fail("hook also failed");
                }),
            },
            process: () =>
              Effect.fail(
                fault === "non-retryable"
                  ? new ProjectionFault({
                      phase: "handler",
                      reason: new OutputRejected({ message: "bad" }),
                    })
                  : "offline",
              ),
          });

          const source = yield* NumericSource;
          yield* source.at({ id: 42 }).create();
          yield* source.at({ id: 42 }).append(["one"]);
          const marks = yield* currentMarks;
          // A checkpoint load failure happens before unitOf.
          const base = declaration.at({ id: 42 });

          const offline = tapLoad((loaded, key) =>
            key.id === base.id
              ? Effect.fail(
                  new ProjectionFault({
                    phase: "load",
                    reason: new StorageFault({
                      operation: "test",
                      message: "offline",
                      isRetryable: true,
                    }),
                  }),
                )
              : loaded,
          );

          const failing = <A, E, R>(self: Effect.Effect<A, E, R>) =>
            fault === "before-unit" ? offline(self) : self;

          const broken = declaration;
          const wakeup = alarm ? yield* ProjectionWakeup.attach(broken).pipe(failing) : undefined;

          if (!alarm)
            yield* Layer.build(Projection.attach(broken, { durable: true })).pipe(failing);
          const registry = yield* Projection.Registry;
          yield* registry.schedule(base);

          if (wakeup) yield* wakeup.run.pipe(failing);
          expect(
            (yield* eventually(registry.failed(broken), (rows) => rows[0]?.stopped === true))[0],
          ).toMatchObject({ stopped: true, attempts: 1, dueAt: Option.none() });
          expect(hooks).toBe(fault === "handler" ? 1 : 0);
          expect(seenId).toBe(fault === "handler" ? 42 : undefined);
          expect((yield* marks.summary(declaration.id, 0)).stopped).toBe(1);
        }),
      );
    }

    it.effect(`an invalid wake time stops the binding as InvalidWakeTime (alarm=${alarm})`, () =>
      Effect.gen(function* () {
        let calls = 0;

        const declaration = Projection.process({
          id: `invalid-wake-${alarm}`,
          params: { id: Schema.FiniteFromString },
          inputs: { source: NumericSource },
          process: () =>
            Effect.sync(() => {
              calls += 1;

              return Projection.wakeAt(-1);
            }),
        });

        const source = yield* NumericSource;
        yield* source.at({ id: 7 }).create();
        yield* source.at({ id: 7 }).append(["one"]);
        const marks = yield* currentMarks;
        const wakeup = alarm ? yield* ProjectionWakeup.attach(declaration) : undefined;

        if (!alarm) yield* Layer.build(Projection.attach(declaration, { durable: true }));
        const registry = yield* Projection.Registry;
        yield* registry.schedule(declaration.at({ id: 7 }));

        if (wakeup) yield* wakeup.run;

        const [row] = yield* eventually(
          registry.failed(declaration),
          (rows) => rows[0]?.stopped === true,
        );

        expect(row).toMatchObject({
          stopped: true,
          attempts: 1,
          dueAt: Option.none(),
          failure: { value: { isRetryable: false, reason: Option.some("InvalidWakeTime") } },
        });
        expect(calls).toBe(1);
        expect((yield* marks.summary(declaration.id, 0)).stopped).toBe(1);
      }),
    );

    it.effect(`a finite binding schedule exhausts without maxAttempts (alarm=${alarm})`, () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(0);
        let hooks = 0;

        const declaration = Projection.process({
          id: `finite-binding-policy-${alarm}`,
          params: { id: Schema.String },
          inputs: { source: Source },
          bindingRetry: {
            schedule: Schedule.recurs(1).pipe(Schedule.addDelay(() => Effect.succeed("2 seconds"))),
            onExhausted: () =>
              Effect.sync(() => {
                hooks += 1;
              }),
          },
          process: () => Effect.fail("offline"),
        });

        const source = yield* Source;
        yield* source.at({ id: "a" }).create();
        yield* source.at({ id: "a" }).append(["one"]);
        const wakeup = alarm ? yield* ProjectionWakeup.attach(declaration) : undefined;

        if (!alarm) yield* Layer.build(Projection.attach(declaration, { durable: true }));
        const registry = yield* Projection.Registry;
        yield* registry.schedule(declaration.at({ id: "a" }));

        if (wakeup) yield* wakeup.run;
        expect(
          (yield* eventually(registry.failed(declaration), (rows) => rows[0]?.attempts === 1))[0]
            ?.dueAt,
        ).toEqual(Option.some(2_000));
        yield* TestClock.adjust(2_000);

        if (wakeup) yield* wakeup.run;
        expect(
          (yield* eventually(registry.failed(declaration), (rows) => rows[0]?.stopped === true))[0],
        ).toMatchObject({ attempts: 2, stopped: true, exhausted: true });
        expect(hooks).toBe(1);
      }),
    );
  }

  it.effect("direct run and follow use attempt 1 and do not apply the binding policy", () =>
    Effect.gen(function* () {
      const attempts: number[] = [];

      const declaration = Projection.process({
        id: "direct-attempt",
        params: { id: Schema.String },
        inputs: { source: Source },
        bindingRetry: {
          maxAttempts: 1,
          onExhausted: () => Effect.die("direct runs must not exhaust"),
        },
        process: (_, __, context) =>
          Effect.sync(() => {
            attempts.push(context.attempt);
          }),
      });

      const source = yield* Source;
      yield* source.at({ id: "direct-run-follow" }).create();
      yield* source.at({ id: "direct-run-follow" }).append(["one"]);
      yield* Projection.run(declaration.at({ id: "direct-run-follow" }));
      yield* source.at({ id: "direct-run-follow" }).append(["two"]);
      yield* Projection.follow(declaration.at({ id: "direct-run-follow" })).pipe(
        Stream.take(1),
        Stream.runDrain,
      );
      expect(attempts).toEqual([1, 1]);
    }),
  );
});
