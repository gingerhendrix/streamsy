import { Array, Predicate } from "effect";
import { headOffset, isReplacedThrough, trimPoint } from "../../offset/index.ts";
import type { StoredMessage, StreamsyOffset } from "../../schema/index.ts";
import { HeadMessages, type MutationRejected, type Operation } from "../mutation.ts";
import { withHorizon, type Entry } from "./state.ts";

type ReplacePrefix = Extract<Operation, { _tag: "ReplacePrefix" }>;

/**
 * Whether the operation has nothing to remove: the trim point already covers `through`, or the
 * stream was never trimmed or compacted and has no message at or below `through`.
 */
const isNoop = (entry: Entry, through: StreamsyOffset): boolean =>
  entry.record.horizon === undefined
    ? !Array.some(entry.messages, ({ offset }) => offset <= through)
    : isReplacedThrough(entry.record.horizon, through);

/** Why storage refuses the operation, or `undefined` when it applies. */
export const rejectReplace = (
  entry: Entry,
  operation: ReplacePrefix,
  forked: boolean,
): MutationRejected["reason"] | undefined => {
  const { config, lifecycle } = entry.record;

  if (config.createdAt !== operation.expectedCreatedAt) return "changed";

  if (forked || lifecycle.forkedFrom !== undefined) return "forked";

  if (isNoop(entry, operation.through)) return undefined;

  if (entry.record.horizon !== operation.expectedHorizon) return "changed";
  const offsets = new Set(Array.map(entry.messages, ({ offset }) => offset));

  if (!offsets.has(operation.through)) return "unknown-offset";

  return Array.every(
    operation.head,
    (message) => !Predicate.isTagged(message, "Copy") || offsets.has(message.offset),
  )
    ? undefined
    : "changed";
};

/** Apply an operation that `rejectReplace` accepted. Returns the number of removed messages. */
export const replacePrefix = (entry: Entry, operation: ReplacePrefix): number => {
  const { head, through } = operation;

  if (isNoop(entry, through)) return 0;
  const stored = new Map(Array.map(entry.messages, (message) => [message.offset, message]));

  const at = (offset: StreamsyOffset): StoredMessage => {
    const message = stored.get(offset);

    if (message === undefined) throw new Error("Replaced message disappeared after preflight");

    return message;
  };

  const { timestamp } = at(through);

  const replacement = Array.map(head, (message, index): StoredMessage => ({
    offset: index === head.length - 1 ? through : headOffset(through, index + 1),
    timestamp,
    data: new Uint8Array(
      HeadMessages.$match(message, {
        Copy: ({ offset }) => at(offset).data,
        Write: ({ data }) => data,
      }),
    ),
  }));

  const kept = Array.filter(entry.messages, ({ offset }) => offset > through);
  const removed = entry.messages.length - kept.length;
  entry.messages = [...replacement, ...kept];
  entry.record = withHorizon(entry.record, { horizon: trimPoint(through) });

  return removed;
};
