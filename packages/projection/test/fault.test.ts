import { expect, test } from "vitest";
import {
  DecodeFault,
  EncodeFault,
  InvalidStreamParams,
  StorageFault,
  StreamBusy,
  StreamId,
  TransportFault,
} from "@streamsy/core";
import { Cause, Effect } from "effect";
import { SqlError } from "effect/sql";
import { hasNonRetryableHandler, retryable as canRetry } from "../src/failure.ts";
import {
  GenerationMismatch,
  HistoryUnavailable,
  IdentityMismatch,
  InputNotFound,
  InvalidRecord,
  InvalidSource,
  InvalidWakeTime,
  NonRetryable,
  OutputRejected,
  ProjectionFault,
  RangeUnreproducible,
  RetiredGeneration,
  SupersededGeneration,
  TokenConflict,
  UnsupportedComposition,
  type ProjectionFaultReason,
} from "../src/fault.ts";
import { storageFault } from "../src/storage-fault.ts";

test("ProjectionFault takes its retry flag from a core reason", () => {
  const reasons = [
    {
      reason: new StorageFault({ operation: "load", message: "busy", isRetryable: true }),
      isRetryable: true,
    },
    {
      reason: new StorageFault({ operation: "load", message: "closed", isRetryable: false }),
      isRetryable: false,
    },
    {
      reason: new TransportFault({ operation: "read", reason: "request", message: "offline" }),
      isRetryable: true,
    },
    {
      reason: new TransportFault({
        operation: "read",
        reason: "configuration",
        message: "bad URL",
      }),
      isRetryable: false,
    },
    { reason: new StreamBusy({ id: StreamId.make("out") }), isRetryable: true },
    { reason: new DecodeFault({ message: "bad" }), isRetryable: false },
    { reason: new EncodeFault({ message: "bad" }), isRetryable: false },
    {
      reason: new InvalidStreamParams({ stream: "s/:id", parameter: "id", message: "bad" }),
      isRetryable: false,
    },
  ];

  for (const { reason, isRetryable: retryable } of reasons) {
    const fault = new ProjectionFault({ phase: "load", reason });
    expect(fault.isRetryable).toBe(retryable);
    expect(fault.message).toBe(reason.message);
    expect(fault.cause).toBe(reason);
  }
});

const sql = (reason: SqlError.SqlErrorReason) =>
  new ProjectionFault({
    phase: "checkpoint",
    reason: storageFault("transaction")(new SqlError.SqlError({ reason })),
  });

test("a SQL failure keeps the SQL retry flag", () => {
  expect(sql(new SqlError.ConnectionError({ cause: new Error("down") })).isRetryable).toBe(true);
  expect(sql(new SqlError.ConstraintError({ cause: new Error("unique") })).isRetryable).toBe(false);
});

for (const [reason, retryable] of [
  [new TokenConflict({ message: "failed" }), true],
  [new HistoryUnavailable({ message: "failed" }), false],
  [new InputNotFound({ message: "failed", stream: "notes" }), false],
  [new RetiredGeneration({ message: "failed" }), false],
  [new RangeUnreproducible({ message: "failed" }), false],
  [new IdentityMismatch({ message: "failed" }), false],
  [new GenerationMismatch({ message: "failed" }), false],
  [new SupersededGeneration({ message: "failed" }), false],
  [new InvalidRecord({ message: "failed" }), false],
  [new InvalidSource({ message: "failed" }), false],
  [new OutputRejected({ message: "failed" }), false],
  [new UnsupportedComposition({ message: "failed" }), false],
  [new InvalidWakeTime({ message: "failed", wakeAt: Number.NaN }), false],
] as const) {
  test(`ProjectionFault classifies ${reason._tag}`, () => {
    expect(new ProjectionFault({ phase: "load", reason }).isRetryable).toBe(retryable);
    expect(reason.isRetryable).toBe(retryable);
  });
}

const handled = (reason: ProjectionFaultReason) =>
  Effect.fail(new ProjectionFault({ phase: "read", input: "notes", reason })).pipe(
    Effect.catchReason("ProjectionFault", "HistoryUnavailable", (unavailable, fault) =>
      Effect.succeed(`${fault.input}: ${unavailable.message}`),
    ),
    Effect.catchTag("ProjectionFault", (fault) => Effect.succeed(fault.reason._tag)),
  );

test("catchReason narrows a ProjectionFault by its reason tag", () => {
  expect(Effect.runSync(handled(new HistoryUnavailable({ message: "gone" })))).toBe("notes: gone");
  expect(Effect.runSync(handled(new TokenConflict({ message: "raced" })))).toBe("TokenConflict");
});

test("typed handler errors opt out with the marker or isRetryable false, and others keep retrying", () => {
  const marked = { _tag: "Rejected", [NonRetryable]: true };
  expect(canRetry(Cause.fail(marked))).toBe(false);
  expect(canRetry(Cause.die(marked))).toBe(true);

  const flagged = { _tag: "Existing", isRetryable: false };
  expect(canRetry(Cause.fail(flagged))).toBe(false);
  expect(canRetry(Cause.die(flagged))).toBe(true);
  expect(hasNonRetryableHandler(Cause.fail(flagged))).toBe(true);
  expect(hasNonRetryableHandler(Cause.fail(marked))).toBe(true);

  // Only a boolean false stops, as core's isRetryableFault reads the flag.
  expect(canRetry(Cause.fail({ _tag: "Retryable", isRetryable: true }))).toBe(true);
  expect(canRetry(Cause.fail({ _tag: "Loose", isRetryable: "no" }))).toBe(true);
  expect(canRetry(Cause.fail({ _tag: "Plain" }))).toBe(true);
  expect(canRetry(Cause.fail("offline"))).toBe(true);

  // A non-retryable ProjectionFault or StorageFault stops, but keeps its own stored reason.
  const fault = new ProjectionFault({
    phase: "handler",
    reason: new OutputRejected({ message: "rejected" }),
  });

  const storage = new StorageFault({ operation: "load", message: "bad", isRetryable: false });

  expect(canRetry(Cause.fail(fault))).toBe(false);
  expect(canRetry(Cause.fail(storage))).toBe(false);
  expect(hasNonRetryableHandler(Cause.fail(fault))).toBe(false);
  expect(hasNonRetryableHandler(Cause.fail(storage))).toBe(false);
});
