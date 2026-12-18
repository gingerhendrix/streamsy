import { Array, Effect, Record, Schedule, Schema } from "effect";
import {
  DecodeFault,
  type InputOffset,
  Offset,
  StreamId,
  type StreamsFault,
  type Streamsy,
} from "@streamsy/core";
import { inputEntries, type InputMap, type InputServices } from "./batch.ts";
import { restore, type Identity } from "./checkpoint-store.ts";
import { offsetsOf } from "@streamsy/core/internal";
import {
  ProjectionFault,
  HistoryUnavailable,
  IdentityMismatch,
  inputNotFound,
  InvalidSource,
} from "./fault.ts";
import type { Readable } from "./snapshot.ts";
import { loader } from "./write/path.ts";
import { isOffset, START } from "./stored-offset.ts";

const Tail = Schema.Struct({ stream: StreamId, offset: Offset, closed: Schema.Boolean });

/** A serializable vector of fixed source tails, keyed by input name. */
export const Tails = Schema.Record(Schema.String, Tail);

export type Tails<Inputs extends InputMap = InputMap> = {
  readonly [Name in keyof Inputs]: typeof Tail.Type;
};

export interface InputLag {
  /** `"-1"` until a pass has read the input. */
  readonly committed: InputOffset;
  readonly target: Offset;
  /** True while the input needs an offset, a close, or settlement of a pinned range. */
  readonly behind: boolean;
}

export interface Lag<Inputs extends InputMap = InputMap> {
  /** True when all source targets are committed and there is no pending unit. */
  readonly caughtUp: boolean;
  readonly inputs: { readonly [Name in keyof Inputs]: InputLag };
}

type Sources<Inputs extends InputMap> = Pick<Identity, "id"> & { readonly inputs: Inputs };

type Checkpointed<Inputs extends InputMap, Q> = Omit<Readable<Inputs, never, Q>, "state">;

const historyUnavailable = (input: string, message: string, cause?: unknown) =>
  new ProjectionFault({ phase: "read", input, reason: new HistoryUnavailable({ message, cause }) });

const head = Effect.fn("Projection.catchUp.head")(function* <R>(
  name: string,
  address: Streamsy.Address<unknown, R>,
): Effect.fn.Return<typeof Tail.Type, ProjectionFault, R> {
  const { wire } = yield* address.stream;

  const storageFailure = (cause: StreamsFault) =>
    new ProjectionFault({ phase: "read", input: name, reason: cause });

  const result = yield* wire.head(address.id).pipe(
    Effect.catchTags({
      StreamNotFound: (cause) =>
        new ProjectionFault({
          phase: "read",
          input: name,
          reason: inputNotFound(address.id, cause),
        }),
      StreamGone: (cause) => historyUnavailable(name, `Input stream ${address.id} is gone`, cause),
      StorageFault: storageFailure,
      TransportFault: storageFailure,
    }),
  );

  if (!isOffset(result.offset))
    return yield* new ProjectionFault({
      phase: "read",
      input: name,
      reason: new InvalidSource({ message: `Head of ${address.id} has an invalid offset` }),
    });

  return { stream: address.id, offset: result.offset, closed: result.closed };
});

/**
 * Whether an input that the binding has not read is behind `target`. Offsets are opaque, so
 * `"-1"` cannot be compared with a tail. One read from the start answers instead: an input with
 * no messages up to the tail is empty, and the next pass saves its real offset. Messages after
 * the tail do not count, so a fixed empty tail stays caught up.
 */
const unreadBehind = Effect.fn("Projection.catchUp.unread")(function* <R>(
  name: string,
  address: Streamsy.Address<unknown, R>,
  target: Offset,
): Effect.fn.Return<boolean, ProjectionFault, R> {
  const { wire } = yield* address.stream;

  const storageFailure = (cause: StreamsFault) =>
    new ProjectionFault({ phase: "read", input: name, reason: cause });

  const result = yield* wire.read(address.id, { offset: START, touch: false }).pipe(
    Effect.catchTags({
      InvalidReadRequest: (cause) =>
        new ProjectionFault({
          phase: "read",
          input: name,
          reason: new InvalidSource({ message: cause.message, cause }),
        }),
      StreamNotFound: (cause) =>
        new ProjectionFault({
          phase: "read",
          input: name,
          reason: inputNotFound(address.id, cause),
        }),
      StreamGone: (cause) => historyUnavailable(name, `Input stream ${address.id} is gone`, cause),
      OffsetGone: (cause) => historyUnavailable(name, cause.message, cause),
      StorageFault: storageFailure,
      TransportFault: storageFailure,
    }),
  );

  if (result.messages.length === 0) return Offset.compare(result.nextOffset, target) < 0;
  // A message appended after the tail was captured does not move the target. Use the first
  // message offset when the read carries it; an opaque read can only say that messages exist.
  const first = offsetsOf(result)?.[0];

  return first === undefined || !isOffset(first) || Offset.compare(first, target) <= 0;
});

/** Capture each resolved input head once. The vector can be reused while producers keep writing. */
export const tails = Effect.fn("Projection.tails")(function* <Inputs extends InputMap>(
  projection: Sources<Inputs>,
): Effect.fn.Return<Tails<Inputs>, ProjectionFault, InputServices<Inputs>> {
  const entries = yield* Effect.forEach(inputEntries(projection.inputs), ([name, address]) =>
    head(name, address).pipe(Effect.map((value) => [name, value] as const)),
  );

  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Each resolved input contributes exactly one entry.
  return Record.fromEntries(entries) as Tails<Inputs>;
});

const validateTails = Effect.fnUntraced(function* (projection: Sources<InputMap>, targets: Tails) {
  const decoded = yield* Schema.decodeEffect(Tails, {
    onExcessProperty: "error",
    reportInput: true,
  })(targets).pipe(
    // Tails can come back from storage or another process, so a bad vector stays typed.
    Effect.mapError(
      (cause) =>
        new ProjectionFault({
          phase: "load",
          reason: new DecodeFault({
            message: `Invalid tails for ${projection.id}: ${cause.message}`,
            cause,
          }),
        }),
    ),
  );

  for (const [name, address] of inputEntries(projection.inputs)) {
    if (decoded[name]?.stream !== address.id)
      return yield* new ProjectionFault({
        phase: "load",
        input: name,
        reason: new IdentityMismatch({
          message: `Tail for ${name} must name stream ${address.id}`,
        }),
      });
  }

  if (Record.size(decoded) !== Record.size(projection.inputs))
    return yield* new ProjectionFault({
      phase: "load",
      reason: new IdentityMismatch({
        message: `Tail input names differ from the declaration of ${projection.id}`,
      }),
    });

  return decoded;
});

const measure = Effect.fnUntraced(function* <Inputs extends InputMap, Q>(
  projection: Checkpointed<Inputs, Q>,
  targets: Tails,
  verifyHeads: boolean,
): Effect.fn.Return<Lag<Inputs>, ProjectionFault, Q | InputServices<Inputs>> {
  const { record } = yield* restore(projection, loader(projection.writePath));

  if (record.ended)
    return yield* new ProjectionFault({
      phase: "load",
      reason: new HistoryUnavailable({
        message: `Binding of ${projection.id} ended after an input was lost`,
      }),
    });

  const entries = yield* Effect.forEach(
    inputEntries(projection.inputs),
    Effect.fnUntraced(function* ([name, address]) {
      // `restore` checked that the record has an offset for every input.
      const committed = record.inputs[name]!;
      // SAFETY: `tails` produced the targets, or `validateTails` matched every input name.
      const target = targets[name]!;

      if (verifyHeads) {
        const current = yield* head(name, address);
        const order = Offset.compare(current.offset, target.offset);

        if (order < 0 || (target.closed && (!current.closed || order !== 0)))
          return yield* historyUnavailable(
            name,
            `Head of ${address.id} no longer contains its tail`,
          );
      }

      const behind =
        (committed === START
          ? yield* unreadBehind(name, address, target.offset)
          : Offset.compare(committed, target.offset) < 0) ||
        (target.closed && record.closed?.[name] !== true) ||
        (record.pending !== undefined && Record.has(record.pending.ranges, name));

      return [name, { committed, target: target.offset, behind }] as const;
    }),
  );

  return {
    caughtUp: record.pending === undefined && Array.every(entries, ([, input]) => !input.behind),
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Each resolved input contributes exactly one entry.
    inputs: Record.fromEntries(entries) as Lag<Inputs>["inputs"],
  };
});

/** Compare fixed source tails with one committed checkpoint, including processed closes. Checks source readiness only. */
export const lag = Effect.fn("Projection.lag")(function* <Inputs extends InputMap, Q>(
  projection: Checkpointed<Inputs, Q>,
  targets?: Tails,
): Effect.fn.Return<Lag<Inputs>, ProjectionFault, Q | InputServices<Inputs>> {
  const fixed =
    targets === undefined ? yield* tails(projection) : yield* validateTails(projection, targets);

  return yield* measure(projection, fixed, targets !== undefined);
});

const pollInterval = "250 millis";

/** Wait for one fixed vector of source tails. The caller controls the timeout. */
export const caughtUp = Effect.fn("Projection.caughtUp")(function* <Inputs extends InputMap, Q>(
  projection: Checkpointed<Inputs, Q>,
  targets?: Tails,
): Effect.fn.Return<void, ProjectionFault, Q | InputServices<Inputs>> {
  const fixed =
    targets === undefined ? yield* tails(projection) : yield* validateTails(projection, targets);

  return yield* measure(projection, fixed, true).pipe(
    Effect.repeat({
      schedule: Schedule.spaced(pollInterval),
      while: (progress) => !progress.caughtUp,
    }),
    Effect.asVoid,
  );
});
