/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and fixtures. */
import { expect, it } from "@effect/vitest";
import { AppendConflict, StorageFault, StreamId } from "@streamsy/core";
import { Array, Context, Effect, Exit, Layer, Option, Queue, Stream } from "effect";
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
import { adminFixture, snapshotFixture, TestFeed, testFeedLayer } from "./support/feed.ts";
import { begin, commit, labels, options, projects, relation, storage } from "./support/fixtures.ts";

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
    expect(fault).toMatchObject({ operation: "connect", isRetryable: retryable, sqlState: code });
    expect(fault.message).toContain(code);
    expect(isRetryable(fault)).toBe(retryable);
  });
}

it("a socket failure without a SQLSTATE is retried", () => {
  const socket = Object.assign(new Error("write EPIPE"), { code: "EPIPE" });
  expect(findSqlState(socket)).toBeUndefined();
  expect(postgresFault("stream", socket).isRetryable).toBe(true);
  expect(postgresFault("stream", socket)).not.toHaveProperty("sqlState");
  expect(postgresFault("stream", "Connection terminated").isRetryable).toBe(true);
});

it("the SQLSTATE is found inside wrapping errors", () => {
  const wrapped = { _tag: "SqlError", reason: { cause: serverError("28P01") } };
  expect(findSqlState(wrapped)).toBe("28P01");
  expect(postgresFault("inspect", wrapped)).toMatchObject({
    isRetryable: false,
    sqlState: "28P01",
  });
});

it("a catalog result that does not decode is not retried", () => {
  expect(malformedResult("inspect", new Error("bad row")).isRetryable).toBe(false);
});

it("core faults follow isRetryableFault and other connector errors are not retried", () => {
  const id = StreamId.make("pg/changes");
  expect(
    isRetryable(new StorageFault({ operation: "append", message: "busy", isRetryable: true })),
  ).toBe(true);
  expect(
    isRetryable(new StorageFault({ operation: "append", message: "full", isRetryable: false })),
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
      isRetryable: false,
      message: "Publication changes is empty",
    });
  }).pipe(Effect.provide(layerWith(options, services(failingAdmin)).pipe(Layer.provide(storage)))),
);

const denied = postgresFault("inspect", serverError("42501"));

const deniedAdmin = Layer.succeed(
  PgAdmin,
  PgAdmin.of({ inspect: Effect.fail(denied), dropSlot: Effect.void }),
);

it.effect("the status failure carries the SQLSTATE of a PostgresFault", () =>
  Effect.gen(function* () {
    const cdc = yield* Service;
    expect(yield* Effect.flip(cdc.await)).toBe(denied);
    const failure = Option.getOrThrow((yield* cdc.status).failure);
    expect(failure).toMatchObject({ tag: "PostgresFault", isRetryable: false, sqlState: "42501" });
  }).pipe(Effect.provide(layerWith(options, services(deniedAdmin)).pipe(Layer.provide(storage)))),
);

it.effect("a failure without a SQLSTATE has no sqlState", () =>
  Effect.gen(function* () {
    const cdc = yield* Service;
    yield* Effect.flip(cdc.await);
    expect(Option.getOrThrow((yield* cdc.status).failure)).not.toHaveProperty("sqlState");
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
              new PostgresFault({ operation: "inspect", message: "refused", isRetryable: true }),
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
      isRetryable: true,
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
    expect(error).toMatchObject({
      _tag: "PostgresFault",
      operation: "connect",
      isRetryable: false,
    });
  }).pipe(Effect.provide(storage)),
);

const healthyAdmin = adminFixture({ tables: [projects, labels], slot: undefined });

/** A live commit's `Stream-Seq` has phase 1: `<generation>-<lsn>-1-<page>`. */
const isLiveCommit = (seq: string | undefined) => seq?.split("-")[2] === "1";

it.live("a live append conflict with no reason stops the connector without an ACK", () =>
  Effect.gen(function* () {
    const conflict = new AppendConflict({ id: StreamId.make("pg/test"), message: "Conflict" });
    // One feed for every pass, so the test can offer messages and read ACKs.
    const feedContext = yield* Layer.build(testFeedLayer);
    const feed = Context.get(feedContext, TestFeed);

    // An older or foreign server refuses the first live commit with no stream-conflict-reason.
    const noReason: MakeServices<never> = (resolved, data, slots) =>
      Layer.mergeAll(
        healthyAdmin,
        Layer.succeedContext(feedContext),
        snapshotFixture([[projects, [{ id: 1, name: "row" }]]]),
        outputLayer(
          resolved,
          {
            wire: {
              ...data.wire,
              append: (id, append) =>
                isLiveCommit(append.seq) ? Effect.fail(conflict) : data.wire.append(id, append),
            },
          },
          slots,
        ),
      );

    const cdc = Context.get(yield* Layer.build(layerWith(options, noReason)), Service);

    yield* cdc.changes.pipe(
      Stream.takeUntil((status) => status.state === "streaming"),
      Stream.runDrain,
    );

    for (const message of [
      begin,
      { tag: "insert", relation: relation(projects), new: { id: 2, name: "live" } } as const,
      commit,
    ])
      yield* feed.offer(message);

    expect(yield* Effect.flip(cdc.await)).toBe(conflict);
    const status = yield* cdc.status;
    expect(status.state).toBe("failed");
    expect(Option.getOrThrow(status.failure)).toMatchObject({
      tag: "AppendConflict",
      isRetryable: false,
    });
    expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
  }).pipe(Effect.scoped, Effect.provide(storage)),
);
