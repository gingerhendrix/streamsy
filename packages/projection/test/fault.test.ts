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
import { retryable as canRetry } from "../src/failure.ts";
import {
  GenerationMismatch,
  HistoryUnavailable,
  IdentityMismatch,
  InvalidRecord,
  InvalidSource,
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
      reason: new StorageFault({ operation: "load", message: "busy", retryable: true }),
      retryable: true,
    },
    {
      reason: new StorageFault({ operation: "load", message: "closed", retryable: false }),
      retryable: false,
    },
    {
      reason: new TransportFault({ operation: "read", reason: "request", message: "offline" }),
      retryable: true,
    },
    {
      reason: new TransportFault({
        operation: "read",
        reason: "configuration",
        message: "bad URL",
      }),
      retryable: false,
    },
    { reason: new StreamBusy({ id: StreamId.make("out") }), retryable: true },
    { reason: new DecodeFault({ message: "bad" }), retryable: false },
    { reason: new EncodeFault({ message: "bad" }), retryable: false },
    {
      reason: new InvalidStreamParams({ stream: "s/:id", parameter: "id", message: "bad" }),
      retryable: false,
    },
  ];

  for (const { reason, retryable } of reasons) {
    const fault = new ProjectionFault({ phase: "load", reason });
    expect(fault.retryable).toBe(retryable);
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
  expect(sql(new SqlError.ConnectionError({ cause: new Error("down") })).retryable).toBe(true);
  expect(sql(new SqlError.ConstraintError({ cause: new Error("unique") })).retryable).toBe(false);
});

for (const [reason, retryable] of [
  [new TokenConflict({ message: "failed" }), true],
  [new HistoryUnavailable({ message: "failed" }), false],
  [new RetiredGeneration({ message: "failed" }), false],
  [new RangeUnreproducible({ message: "failed" }), false],
  [new IdentityMismatch({ message: "failed" }), false],
  [new GenerationMismatch({ message: "failed" }), false],
  [new SupersededGeneration({ message: "failed" }), false],
  [new InvalidRecord({ message: "failed" }), false],
  [new InvalidSource({ message: "failed" }), false],
  [new OutputRejected({ message: "failed" }), false],
  [new UnsupportedComposition({ message: "failed" }), false],
] as const) {
  test(`ProjectionFault classifies ${reason._tag}`, () => {
    expect(new ProjectionFault({ phase: "load", reason }).retryable).toBe(retryable);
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

test("typed handler errors opt out with the marker and ordinary errors keep retrying", () => {
  const marked = { _tag: "Rejected", [NonRetryable]: true };
  expect(canRetry(Cause.fail(marked))).toBe(false);
  expect(canRetry(Cause.die(marked))).toBe(true);
  expect(canRetry(Cause.fail({ _tag: "Existing", retryable: false }))).toBe(true);
});
