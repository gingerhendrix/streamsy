// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Array, Effect, Option, Result, Stream } from "effect";
import type { StorageFault } from "../fault.ts";
import { before, isPrefixReplaced, isStreamsyOffset, trimPoint } from "../offset/index.ts";
import type {
  Offset,
  StoredMessage,
  StreamId,
  StreamRecord,
  StreamsyOffset,
} from "../schema/index.ts";
import { HeadMessages, Operations, type HeadMessage } from "../storage/mutation.ts";
import type { StorageShape } from "../storage/storage.ts";
import { decodeStateWire } from "../toolkit/state-wire.ts";
import {
  InvalidTrimRequest,
  StreamBusy,
  StreamGone,
  StreamNotFound,
  type TrimError,
} from "./errors.ts";
import { expireIfNeeded } from "./expiry.ts";
import type { ReplaceOptions, TrimOptions } from "./options.ts";
import type { TrimResult } from "./results.ts";
import { streamSpan } from "./stream-span.ts";

/** Plans before a replace gives up with `StreamBusy`. Only another replace or a delete costs one. */
const REPLACE_ATTEMPT_LIMIT = 5;

/** Messages that the plan holds at once. */
const PLAN_PAGE = 1000;

/** The last upsert of a live row: where it is stored, and the snapshot it was written in. */
interface LiveRow {
  readonly offset: StreamsyOffset;
  readonly epoch: number;
}

/** The rows at an offset, as a fold of the messages up to it. It holds no row value. */
interface Plan {
  /** In the order of `offset`. The key is the JSON of the row's type and key. */
  readonly live: Map<string, LiveRow>;
  epoch: number;
  open: boolean;
  /** The last message that was read. */
  last: StreamsyOffset | undefined;
}

/** The rules of `StateTable.apply`, with an offset in place of each value. */
const step = (plan: Plan, { offset, data }: StoredMessage) =>
  Effect.map(decodeStateWire(new TextDecoder().decode(data)), (message) => {
    plan.last = offset;

    if ("type" in message) {
      const key = JSON.stringify([message.type, message.key]);
      // A map keeps the place of a key that it has. Deleting it first keeps the offset order.
      plan.live.delete(key);

      if ("value" in message) plan.live.set(key, { offset, epoch: plan.epoch });

      return;
    }

    switch (message.headers.control) {
      case "reset":
        plan.live.clear();
        plan.open = false;
        break;
      case "snapshot-start":
        plan.epoch += 1;
        plan.open = true;
        break;
      case "snapshot-end":
        if (plan.open)
          for (const [key, row] of plan.live) if (row.epoch < plan.epoch) plan.live.delete(key);
        plan.open = false;
        break;
    }
  });

/** The messages at or below `through`, oldest first, in pages. It takes no lock. */
const messagesThrough = (
  storage: StorageShape,
  id: StreamId,
  through: StreamsyOffset,
): Stream.Stream<StoredMessage, StorageFault> =>
  Stream.paginate(undefined, (after: StreamsyOffset | undefined) =>
    storage
      .messages(id, { after, until: through, limit: PLAN_PAGE })
      .pipe(
        Effect.map((page) => [
          page,
          page.length < PLAN_PAGE ? Option.none() : Option.some(page.at(-1)?.offset),
        ]),
      ),
  );

/** Fold the messages at or below `through` into the rows at that offset. */
const makePlan = Effect.fn("Protocol.compact.plan")(function* (
  storage: StorageShape,
  id: StreamId,
  through: StreamsyOffset,
): Effect.fn.Return<Plan, InvalidTrimRequest | StorageFault> {
  const plan: Plan = { live: new Map(), epoch: 0, open: false, last: undefined };

  yield* messagesThrough(storage, id, through).pipe(
    Stream.runForEach((message) =>
      step(plan, message).pipe(
        Effect.mapError(
          () =>
            new InvalidTrimRequest({
              id,
              message: `The message at ${message.offset} is not a State message`,
            }),
        ),
      ),
    ),
  );

  return plan;
});

const control = (name: "reset" | "snapshot-start" | "snapshot-end"): HeadMessage =>
  HeadMessages.Write({
    data: new TextEncoder().encode(JSON.stringify({ headers: { control: name } })),
  });

/** The stored snapshot. `reset` also clears a reader that stopped inside an older snapshot. */
const snapshotOf = ({ live }: Plan): ReadonlyArray<HeadMessage> => [
  control("reset"),
  control("snapshot-start"),
  ...Array.map([...live.values()], ({ offset }) => HeadMessages.Copy({ offset })),
  control("snapshot-end"),
];

/** What a plan stores in place of the messages that it removes. */
interface Replacement {
  readonly head: ReadonlyArray<HeadMessage>;
  /** Whether a reader below `through` can read on from the head, as from a stored snapshot. */
  readonly resumable: boolean;
}

/** The trim point that the plan read, and the new one. */
interface Horizons {
  expectedHorizon?: StreamsyOffset;
  horizon?: StreamsyOffset;
}

/**
 * Replace the messages at or below `through` with the messages that `plan` decides. The plan
 * runs without a lock, because only another replace or a delete can change those messages.
 * Storage then checks the plan and applies it in one transaction. A plan that met such a change
 * runs again, and so does one that returns `None`.
 */
const replacePrefix = Effect.fnUntraced(function* <E, R>(
  storage: StorageShape,
  id: StreamId,
  through: Offset,
  plan: (through: StreamsyOffset) => Effect.Effect<Option.Option<Replacement>, E, R>,
): Effect.fn.Return<TrimResult, TrimError | StorageFault | E, R> {
  const invalid = (message: string) => new InvalidTrimRequest({ id, message });
  const unknown = () => invalid(`${through} is not the offset of a message in this stream`);

  const forked = () =>
    invalid("A stream that has a fork or is a fork cannot be trimmed or compacted");

  if (!isStreamsyOffset(through)) return yield* unknown();

  for (let attempt = 0; attempt < REPLACE_ATTEMPT_LIMIT; attempt++) {
    // The record comes before the messages, so storage finds each replace since this read: one
    // that kept the oldest offset has changed the horizon.
    const found = yield* expireIfNeeded(storage, id);

    if (Option.isNone(found)) return yield* new StreamNotFound({ id });
    const record = found.value;
    const { horizon } = record;

    if (record.lifecycle.softDeleted) return yield* new StreamGone({ id });

    if (record.lifecycle.forkedFrom !== undefined) return yield* forked();

    if (through > record.currentOffset) return yield* unknown();

    // Read the message at `through` before the oldest one. If another replace removes it
    // between the two reads, the oldest one then shows that nothing is left to do. Read the
    // oldest one before the plan: storage checks it, so it finds each replace since this read.
    const target = yield* storage.messages(id, {
      after: before(through),
      until: through,
      limit: 1,
    });

    const oldest = yield* oldestOffset(storage, id);

    if (oldest === undefined || isPrefixReplaced({ oldest, horizon }, through))
      return { removed: 0 };

    if (target.length === 0) return yield* unknown();
    const planned = yield* Effect.result(plan(through));

    if (Result.isFailure(planned)) {
      // A plan that read past another replace saw only a part of the messages, so its failure
      // says nothing about the stream. Plan again.
      if (yield* isReplaced(storage, record, oldest)) continue;

      return yield* Effect.fail(planned.failure);
    }

    if (Option.isNone(planned.success)) continue;
    const { head, resumable } = planned.success.value;
    const horizons: Horizons = {};

    if (horizon !== undefined) horizons.expectedHorizon = horizon;

    if (!resumable) horizons.horizon = trimPoint(through, head.length);

    const removed = yield* storage
      .mutate({
        operations: [
          Operations.ReplacePrefix({
            streamId: id,
            through,
            expectedCreatedAt: record.config.createdAt,
            expectedOldest: oldest,
            head,
            ...horizons,
          }),
        ],
      })
      .pipe(
        Effect.uninterruptible,
        Effect.map(({ results: [result] }) =>
          Option.some("removed" in result ? result.removed : 0),
        ),
        Effect.catchTag(
          "MutationRejected",
          ({ reason }): Effect.Effect<Option.Option<number>, TrimError> => {
            switch (reason) {
              case "changed":
                return Effect.succeedNone;
              case "not-found":
                return Effect.fail(new StreamNotFound({ id }));
              case "gone":
                return Effect.fail(new StreamGone({ id }));
              case "forked":
                return Effect.fail(forked());
              case "unknown-offset":
                return Effect.fail(unknown());
              default:
                return Effect.die(new Error(`Unexpected replace rejection: ${reason}`));
            }
          },
        ),
      );

    if (Option.isSome(removed)) return { removed: removed.value };
  }

  return yield* new StreamBusy({ id });
});

const oldestOffset = (storage: StorageShape, id: StreamId) =>
  storage.messages(id, { limit: 1 }).pipe(Effect.map(([oldest]) => oldest?.offset));

/** Whether another replace or a delete changed the stream since `record` and `oldest` were read. */
const isReplaced = Effect.fnUntraced(function* (
  storage: StorageShape,
  record: StreamRecord,
  oldest: StreamsyOffset,
) {
  const latest = yield* storage.record(record.id);

  return (
    Option.isNone(latest) ||
    latest.value.lifecycle.softDeleted ||
    latest.value.config.createdAt !== record.config.createdAt ||
    latest.value.horizon !== record.horizon ||
    (yield* oldestOffset(storage, record.id)) !== oldest
  );
});

/** Replace the messages at or below `through` with a snapshot of the rows at that offset. */
export const compact = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  options: TrimOptions,
): Effect.fn.Return<TrimResult, TrimError | StorageFault> {
  return yield* replacePrefix(
    storage,
    id,
    options.through,
    Effect.fnUntraced(function* (through) {
      const plan = yield* makePlan(storage, id, through);

      // Another replace or a delete removed the rest of the messages during the plan.
      if (plan.last !== through) return Option.none();

      if (plan.open)
        return yield* new InvalidTrimRequest({
          id,
          message: `A State snapshot is open at ${through}`,
        });

      return Option.some({ head: snapshotOf(plan), resumable: true });
    }),
  );
}, streamSpan("Protocol.compact"));

/** Remove the messages at or below `through`. */
export const trim = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  options: TrimOptions,
): Effect.fn.Return<TrimResult, TrimError | StorageFault> {
  return yield* replacePrefix(storage, id, options.through, () =>
    Effect.succeedSome({ head: [], resumable: false }),
  );
}, streamSpan("Protocol.trim"));

/** Replace the messages at or below `through` with the messages that `options.replace` returns. */
export const replace = Effect.fnUntraced(function* <E2, R>(
  storage: StorageShape,
  id: StreamId,
  options: ReplaceOptions<StorageFault, E2, R>,
): Effect.fn.Return<TrimResult, TrimError | StorageFault | E2, R> {
  return yield* replacePrefix(
    storage,
    id,
    options.through,
    Effect.fnUntraced(function* (through) {
      const head = yield* Stream.suspend(() =>
        options.replace(messagesThrough(storage, id, through)),
      ).pipe(Stream.runCollect);

      for (const message of head)
        if (HeadMessages.$is("Copy")(message) && message.offset > through)
          return yield* new InvalidTrimRequest({
            id,
            message: `${message.offset} is after ${through}, so it cannot be copied`,
          });

      return Option.some({ head, resumable: false });
    }),
  );
}, streamSpan("Protocol.replace"));
