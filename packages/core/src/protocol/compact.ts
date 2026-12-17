// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Array, Effect, Option } from "effect";
import type { StorageFault } from "../fault.ts";
import { before, isPrefixReplaced, isStreamsyOffset } from "../offset/index.ts";
import type { StoredMessage, StreamId, StreamsyOffset } from "../schema/index.ts";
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
import type { TrimOptions } from "./options.ts";
import type { TrimResult } from "./results.ts";
import { streamSpan } from "./stream-span.ts";

/** Plans before a compact gives up with `StreamBusy`. Only another compact or a delete costs one. */
const COMPACT_ATTEMPT_LIMIT = 5;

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

/** Page through the messages at or below `through`. It takes no lock. */
const makePlan = Effect.fn("Protocol.compact.plan")(function* (
  storage: StorageShape,
  id: StreamId,
  through: StreamsyOffset,
): Effect.fn.Return<Plan, InvalidTrimRequest | StorageFault> {
  const plan: Plan = { live: new Map(), epoch: 0, open: false, last: undefined };

  while (true) {
    const page = yield* storage.messages(id, {
      after: plan.last,
      until: through,
      limit: PLAN_PAGE,
    });

    for (const message of page)
      yield* step(plan, message).pipe(
        Effect.mapError(
          () =>
            new InvalidTrimRequest({
              id,
              message: `The message at ${message.offset} is not a State message`,
            }),
        ),
      );

    if (page.length < PLAN_PAGE) return plan;
  }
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

/**
 * Replace the messages at or below `through` with a snapshot of the rows at that offset. The
 * plan runs without a lock, because only another compact or a delete can change those messages.
 * Storage then checks the plan and applies it in one transaction.
 */
export const compact = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  { through }: TrimOptions,
): Effect.fn.Return<TrimResult, TrimError | StorageFault> {
  const invalid = (message: string) => new InvalidTrimRequest({ id, message });
  const unknown = () => invalid(`${through} is not the offset of a message in this stream`);
  const forked = () => invalid("A stream that has a fork or is a fork cannot be compacted");

  if (!isStreamsyOffset(through)) return yield* unknown();

  for (let attempt = 0; attempt < COMPACT_ATTEMPT_LIMIT; attempt++) {
    const found = yield* expireIfNeeded(storage, id);

    if (Option.isNone(found)) return yield* new StreamNotFound({ id });
    const record = found.value;

    if (record.lifecycle.softDeleted) return yield* new StreamGone({ id });

    if (record.lifecycle.forkedFrom !== undefined) return yield* forked();

    if (through > record.currentOffset) return yield* unknown();

    // Read the message at `through` before the oldest one. If another compact removes it
    // between the two reads, the oldest one then shows that nothing is left to do. Read the
    // oldest one before the plan: storage checks it, so it finds each compact since this read.
    const target = yield* storage.messages(id, {
      after: before(through),
      until: through,
      limit: 1,
    });

    const [oldest] = yield* storage.messages(id, { limit: 1 });

    if (oldest === undefined || isPrefixReplaced(oldest.offset, through)) return { removed: 0 };

    if (target.length === 0) return yield* unknown();
    const plan: Plan = yield* makePlan(storage, id, through);

    // Another compact or a delete removed the rest of the messages during the plan.
    if (plan.last !== through) continue;

    if (plan.open) return yield* invalid(`A State snapshot is open at ${through}`);

    const removed = yield* storage
      .mutate({
        operations: [
          Operations.ReplacePrefix({
            streamId: id,
            through,
            expectedCreatedAt: record.config.createdAt,
            expectedOldest: oldest.offset,
            head: snapshotOf(plan),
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
                return Effect.die(new Error(`Unexpected compact rejection: ${reason}`));
            }
          },
        ),
      );

    if (Option.isSome(removed)) return { removed: removed.value };
  }

  return yield* new StreamBusy({ id });
}, streamSpan("Protocol.compact"));
