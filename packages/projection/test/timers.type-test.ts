import { Effect, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";

class Input extends Streamsy.json<Input>()("TimerTypes/Input", "timer-types", {
  schema: Schema.Finite,
}) {}

class Accepted extends Streamsy.frontierStream<Accepted>()(
  "TimerTypes/Accepted",
  "timer-accepted",
) {}

const definition = {
  id: "timer",
  params: {},
  inputs: { input: Input },
  process: () => Effect.succeed(Projection.wakeAt(1000)),
};

Projection.process({ ...definition });

Projection.process({ ...definition, transaction: true });

Projection.process({ ...definition, outputs: {}, transaction: true });

Projection.process({ ...definition, frontier: Accepted, transaction: true });

declare const flag: boolean;

// oxlint-disable-next-line typescript/no-explicit-any -- Compatibility with type-erased existing handlers.
declare const anyValue: any;

declare const unknownValue: unknown;

// 1 conditional wake in a generator
Projection.process({
  ...definition,
  process: () =>
    Effect.gen(function* () {
      yield* Effect.void;

      if (flag) return Projection.wakeAt(1);

      return undefined;
    }),
});

// 3 number handler on each path
Projection.process({ ...definition, process: () => Effect.succeed(1) });

Projection.process({ ...definition, transaction: true, process: () => Effect.succeed(1) });

Projection.process({
  ...definition,
  outputs: {},
  transaction: true,
  process: () => Effect.succeed(1),
});

// 4 failure-only
Projection.process({ ...definition, process: () => Effect.fail("x" as const) });

// 5 any and unknown
export const anyCase = Projection.process({
  ...definition,
  process: () => Effect.succeed(anyValue),
});

export const unknownCase = Projection.process({
  ...definition,
  process: () => Effect.succeed(unknownValue),
});

// 8 timer with outputs and prepare
Projection.process({
  ...definition,
  outputs: {},
  transaction: true,
  prepare: () => Effect.succeed(3),
  process: (_b, _u, context) => Effect.succeed(Projection.wakeAt(context.prepared)),
});

// 9 number | WakeAt
Projection.process({
  ...definition,
  process: () => Effect.succeed(flag ? 1 : Projection.wakeAt(1)),
});

// 10 run and attach accept a timer declaration
const timer = Projection.process({
  ...definition,
  process: () => Effect.succeed(Projection.wakeAt(1)),
});

export const ran = Projection.run(timer.singleton);

export const attached = Projection.attach(timer);

Projection.process({ ...definition, process: () => Effect.succeed(1) });
