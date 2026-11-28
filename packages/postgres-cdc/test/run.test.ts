/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and fixtures. */
import { expect, it } from "@effect/vitest";
import { AppendConflict, StorageFault, StreamId } from "@streamsy/core";
import { Array, Effect, Exit, Layer, Option, Stream } from "effect";
import { PgAdmin } from "../src/admin.ts";
import {
  findSqlState,
  malformedResult,
  PostgresFault,
  postgresFault,
  PublicationMismatch,
} from "../src/errors.ts";
import { outputLayer } from "../src/output.ts";
import { isRetryable, layerWith, runWith, Service, type MakeServices } from "../src/run.ts";
import { snapshotFixture, testFeedLayer } from "./support/feed.ts";
import { options, projects, storage, labels } from "./support/fixtures.ts";

/** A Postgres server error as pg reports it. */
const serverError = (code: string) =>
  Object.assign(new Error(`server says ${code}`), { code, severity: "ERROR" });

for (const [code, retryable] of [
  ["08006", true],
  ["40001", true],
  ["53300", true],
  ["55006", true],
  ["57P01", true],
  ["28P01", false],
  ["42501", false],
  ["42704", false],
  ["3D000", false],
  ["22P02", false],
] as const) {
  it(`SQLSTATE ${code} is ${retryable ? "" : "not "}retried`, () => {
    const fault = postgresFault("connect", serverError(code));
    expect(fault).toMatchObject({ operation: "connect", retryable });
    expect(fault.message).toContain(code);
    expect(isRetryable(fault)).toBe(retryable);
  });
}

it("a socket failure without a SQLSTATE is retried", () => {
  const socket = Object.assign(new Error("write EPIPE"), { code: "EPIPE" });
  expect(findSqlState(socket)).toBeUndefined();
  expect(postgresFault("stream", socket).retryable).toBe(true);
  expect(postgresFault("stream", "Connection terminated").retryable).toBe(true);
});

it("the SQLSTATE is found inside wrapping errors", () => {
  const wrapped = { _tag: "SqlError", reason: { cause: serverError("28P01") } };
  expect(findSqlState(wrapped)).toBe("28P01");
  expect(postgresFault("inspect", wrapped).retryable).toBe(false);
});

it("a catalog result that does not decode is not retried", () => {
  expect(malformedResult("inspect", new Error("bad row")).retryable).toBe(false);
});

it("core faults follow isRetryableFault and other connector errors are not retried", () => {
  const id = StreamId.make("pg/changes");
  expect(
    isRetryable(new StorageFault({ operation: "append", message: "busy", retryable: true })),
  ).toBe(true);
  expect(
    isRetryable(new StorageFault({ operation: "append", message: "full", retryable: false })),
  ).toBe(false);
  expect(isRetryable(new AppendConflict({ id, message: "Sequence conflict" }))).toBe(false);
  expect(isRetryable(new PublicationMismatch({ message: "no" }))).toBe(false);
});

const services =
  (admin: Layer.Layer<PgAdmin>): MakeServices<never> =>
  (resolved, data, slots) =>
    Layer.mergeAll(
      admin,
      testFeedLayer,
      snapshotFixture([[projects, [{ id: 1, name: "row" }]]]),
      outputLayer(resolved, data, slots),
    );

const mismatch = new PublicationMismatch({ message: "Publication changes is empty" });

const failingAdmin = Layer.succeed(
  PgAdmin,
  PgAdmin.of({ inspect: Effect.fail(mismatch), dropSlot: Effect.void }),
);

it.effect("run fails with the first failure it does not retry", () =>
  Effect.gen(function* () {
    const exit = yield* Effect.exit(runWith(options, services(failingAdmin)));
    expect(exit).toEqual(Exit.fail(mismatch));
  }).pipe(Effect.provide(storage)),
);

it.effect("a bad option is a defect, not a typed failure", () =>
  Effect.gen(function* () {
    const exit = yield* Effect.exit(runWith({ ...options, pageSize: 0 }, services(failingAdmin)));
    expect(Exit.hasDies(exit)).toBe(true);
  }).pipe(Effect.provide(storage)),
);

it.effect("layer exposes the failed status and await fails with the error", () =>
  Effect.gen(function* () {
    const cdc = yield* Service;
    expect(yield* Effect.flip(cdc.await)).toBe(mismatch);
    const status = yield* cdc.status;
    expect(status).toMatchObject({ state: "failed", generation: Option.none() });
    expect(Option.getOrThrow(status.failure)).toMatchObject({
      tag: "PublicationMismatch",
      retryable: false,
      message: "Publication changes is empty",
    });
  }).pipe(Effect.provide(layerWith(options, services(failingAdmin)).pipe(Layer.provide(storage)))),
);

it.live("a retryable failure reports retrying, then the next pass streams", () => {
  let attempts = 0;

  const flaky = Layer.succeed(
    PgAdmin,
    PgAdmin.of({
      inspect: Effect.suspend(() =>
        ++attempts === 1
          ? Effect.fail(
              new PostgresFault({ operation: "inspect", message: "refused", retryable: true }),
            )
          : Effect.succeed({ tables: [projects, labels], slot: undefined }),
      ),
      dropSlot: Effect.void,
    }),
  );

  return Effect.gen(function* () {
    const cdc = yield* Service;

    const states = yield* cdc.changes.pipe(
      Stream.takeUntil((status) => status.state === "streaming"),
      Stream.runCollect,
    );

    expect(Array.map(states, (status) => status.state)).toEqual([
      "starting",
      "retrying",
      "snapshotting",
      "snapshotting",
      "streaming",
    ]);
    expect(Option.getOrThrow(states[1]!.failure)).toMatchObject({
      tag: "PostgresFault",
      retryable: true,
    });
    expect(states[4]).toMatchObject({
      generation: Option.some(1),
      lsn: Option.some("0000000000000010"),
      failure: Option.none(),
    });
    expect(attempts).toBe(2);
    // A streaming connector has not failed, so await does not complete.
    expect(Option.isNone(yield* Effect.timeoutOption(cdc.await, "50 millis"))).toBe(true);
  }).pipe(
    Effect.scoped,
    Effect.provide(layerWith(options, services(flaky)).pipe(Layer.provide(storage))),
  );
});

const broken: MakeServices<Error> = (resolved, data, slots) =>
  services(failingAdmin)(resolved, data, slots).pipe(
    Layer.provide(Layer.effectDiscard(Effect.fail(serverError("28P01")))),
  );

it.effect("a run whose services cannot be built fails with a PostgresFault", () =>
  Effect.gen(function* () {
    const error = yield* Effect.flip(runWith(options, broken));
    expect(error).toMatchObject({ _tag: "PostgresFault", operation: "connect", retryable: false });
  }).pipe(Effect.provide(storage)),
);
