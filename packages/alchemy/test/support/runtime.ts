import { Effect, Layer } from "effect";
import type { Callback, CallbackFactory, CallbackScheduleOptions } from "alchemy/Callback";
import { RuntimeContext } from "alchemy/RuntimeContext";

/** One pending job of the fake host, as Alchemy stores it. */
export interface FakeJob {
  readonly at: number;
  readonly payload: unknown;
  readonly progress: number | undefined;
}

const atOf = (options: CallbackScheduleOptions<unknown>) => {
  if (options.at === undefined) throw new Error("The fake host takes `at` only");

  // A Date converts to its epoch milliseconds.
  return Number(options.at);
};

/**
 * A `RuntimeContext` whose `makeCallback` keeps jobs in memory. It records
 * each registered name and each `schedule`, so a test can read what the
 * shared-mode slot asked Alchemy for. It does not dispatch anything.
 */
export const fakeRuntime = () => {
  const names: Array<string> = [];
  const jobs = new Map<string, FakeJob>();
  const schedules: Array<{ readonly key: string; readonly options: FakeJob }> = [];

  const makeCallback: CallbackFactory = <Payload>(name: string) =>
    Effect.sync((): Callback<Payload> => {
      names.push(name);

      return {
        schedule: (id, options) =>
          Effect.sync(() => {
            const job = { at: atOf(options), payload: options.payload, progress: options.progress };
            jobs.set(`${name}:${id}`, job);
            schedules.push({ key: `${name}:${id}`, options: job });
          }),
        cancel: (id) =>
          Effect.sync(() => {
            jobs.delete(`${name}:${id}`);
          }),
        getStatus: (id) =>
          Effect.sync(() => {
            const job = jobs.get(`${name}:${id}`);

            return job === undefined
              ? undefined
              : {
                  scheduledAt: job.at,
                  retryAt: undefined,
                  attempts: 0,
                  parked: false,
                  progress: job.progress,
                };
          }),
      };
    });

  const layer = Layer.succeed(RuntimeContext, {
    Type: "Test",
    id: "test",
    env: {},
    get: () => Effect.undefined,
    set: (id) => Effect.succeed(id),
    makeCallback,
  });

  return { layer, names, jobs, schedules };
};

/** For exclusive-mode tests: registering a callback dies. */
export const noCallbacks = Layer.succeed(RuntimeContext, {
  Type: "Test",
  id: "test",
  env: {},
  get: () => Effect.undefined,
  set: (id) => Effect.succeed(id),
  makeCallback: (name) => Effect.die(new Error(`Exclusive mode registered callback ${name}`)),
});
