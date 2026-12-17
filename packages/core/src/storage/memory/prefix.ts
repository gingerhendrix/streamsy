import { Array, Predicate } from "effect";
import { headOffset, isPrefixReplaced } from "../../offset/index.ts";
import type { StoredMessage, StreamsyOffset } from "../../schema/index.ts";
import { HeadMessages, type MutationRejected, type Operation } from "../mutation.ts";
import { withHorizon, type Entry } from "./state.ts";

type ReplacePrefix = Extract<Operation, { _tag: "ReplacePrefix" }>;

/** An entry's own messages can be out of order, so this looks at each one. */
export const oldestOffset = (entry: Entry): StreamsyOffset | undefined =>
  Array.reduce(
    entry.messages,
    undefined,
    (oldest: StreamsyOffset | undefined, { offset }): StreamsyOffset | undefined =>
      oldest === undefined || offset < oldest ? offset : oldest,
  );

/** Why storage refuses the operation, or `undefined` when it applies. */
export const rejectReplace = (
  entry: Entry,
  operation: ReplacePrefix,
  forked: boolean,
): MutationRejected["reason"] | undefined => {
  const { config, lifecycle } = entry.record;

  if (config.createdAt !== operation.expectedCreatedAt) return "changed";

  if (forked || lifecycle.forkedFrom !== undefined) return "forked";

  const { horizon } = entry.record;
  const oldest = oldestOffset(entry);

  if (isPrefixReplaced({ oldest, horizon }, operation.through)) return undefined;

  if (oldest !== operation.expectedOldest || horizon !== operation.expectedHorizon)
    return "changed";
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

  if (isPrefixReplaced({ oldest: oldestOffset(entry), horizon: entry.record.horizon }, through))
    return 0;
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
  entry.record = withHorizon(entry.record, operation);

  return removed;
};
