import { DurableState, StreamAddress } from "@streamsy/core";
import { Array, DateTime, Effect, Predicate, Schema, Stream } from "effect";
import { mapChange, type Change } from "./changes.ts";
import { PostgresFault, transactionTooLarge, type PostgresCdcError } from "./errors.ts";
import type { Collections, Table } from "./options.ts";
import type { DataOutput, OutputError } from "./output.ts";
import { encodePosition, lsnHex, lsnValue } from "./position.ts";
import type { FeedSession, Message } from "./replication.ts";

/** A TRUNCATE committed. The next pass starts a new generation and a full snapshot. */
class Resnapshot extends Schema.TaggedError<Resnapshot, { readonly brand: unique symbol }>()(
  "Resnapshot",
  {},
) {}

/** Where frontier rows go: the `Streamsy.frontier` collection and the row's `stream`. */
export interface FrontierTarget {
  readonly collection: string;
  readonly source: string;
}

/** The frontier row: the output reflects `source` up to the LSN, as 16 hex digits. */
export const frontierRow = (target: FrontierTarget, lsn: string): Change =>
  DurableState.upsert(target.collection, { stream: target.source, offset: lsnHex(lsn) });

export interface ConsumeOptions {
  readonly maxTransactionChanges: number;
  /** Ends each commit append with a frontier row. Unset: no frontier rows. */
  readonly frontier?: FrontierTarget | undefined;
  /** Runs after the `reset` append and before its ACK. It persists the recovery intent. */
  readonly beforeResetAck?: (lsn: string) => Effect.Effect<void, OutputError>;
  /** Runs when the output holds a commit, with its end LSN. */
  readonly onCommit?: (lsn: string) => Effect.Effect<void>;
}

const withHeaders = (change: Change, headers: DurableState.ChangeHeaders): Change => {
  if (Predicate.isTagged(change, "Upsert"))
    return DurableState.upsert(change.type, change.value, { headers });

  return change.oldValue === undefined
    ? DurableState.remove(change.type, change.key, { headers })
    : DurableState.remove(change.type, change.key, { oldValue: change.oldValue, headers });
};

const isRowChange = (message: Message) =>
  message.tag === "insert" ||
  message.tag === "update" ||
  message.tag === "delete" ||
  message.tag === "truncate";

/**
 * One consumer owns all transaction state. A commit is one append. Only the return
 * from that append advances the ACK. Succeeds with `true` after a TRUNCATE, and with
 * `false` when the feed ends.
 */
export const consume = Effect.fn("PostgresCdc.consume")(function* (
  session: FeedSession,
  output: DataOutput,
  tables: ReadonlyArray<Table>,
  generation: number,
  options: ConsumeOptions,
) {
  let xid = "";
  let pending: Change[] = [];
  let truncated = false;
  let changes = 0;
  let inTransaction = false;
  let durableLsn = session.startLsn ?? "0/0";
  const limit = options.maxTransactionChanges;

  /** Append the transaction, then ACK it. `true` when it held a TRUNCATE. */
  const commit = Effect.fnUntraced(function* (lsn: string, commitMicros: number) {
    const position = encodePosition({ generation, lsn, phase: 1 });
    const timestamp = DateTime.formatIso(DateTime.makeUnsafe(Math.floor(commitMicros / 1000)));

    const changed = Array.map(pending, (change) => withHeaders(change, { txid: xid, timestamp }));

    // A reset stands alone: the stream has no frontier until the new snapshot ends.
    // Otherwise the frontier row is last, with the default txid, even with no change.
    const entries: ReadonlyArray<DurableState.Entry<Collections>> = truncated
      ? [StreamAddress.reset()]
      : options.frontier
        ? [...changed, frontierRow(options.frontier, lsn)]
        : changed;

    const events = DurableState.changes(output.address, { offset: position }, entries);

    // Without a frontier collection, a commit with no mapped change appends nothing.
    if (Array.isReadonlyArrayNonEmpty(events)) yield* output.append(position, events);

    if (truncated && options.beforeResetAck) yield* options.beforeResetAck(lsn);
    yield* session.acknowledge(lsn);
    durableLsn = lsn;
    inTransaction = false;
    pending = [];

    if (options.onCommit) yield* options.onCommit(lsn);

    return truncated;
  });

  const keepalive = Effect.fnUntraced(function* (walEnd: string, caughtUp: boolean) {
    const target =
      !inTransaction && caughtUp && lsnValue(walEnd) > lsnValue(durableLsn) ? walEnd : durableLsn;

    yield* session.acknowledge(target);
    durableLsn = target;
  });

  const handle = (message: Message): Effect.Effect<void, PostgresCdcError | Resnapshot> => {
    if (isRowChange(message) && ++changes > limit)
      return Effect.fail(transactionTooLarge(xid, limit));

    switch (message.tag) {
      case "keepalive":
        return message.respond ? keepalive(message.walEnd, message.caughtUp) : Effect.void;
      case "begin":
        return Effect.sync(() => {
          inTransaction = true;
          // pg-logical-replication reads the protocol xid as a signed int32. Postgres transaction IDs are unsigned.
          xid = (message.xid >>> 0).toString();
          pending = [];
          truncated = false;
          changes = 0;
        });
      case "commit":
        return message.commitEndLsn === null
          ? Effect.fail(
              new PostgresFault({
                operation: "stream",
                message: "A commit message has no end LSN",
                isRetryable: true,
              }),
            )
          : commit(message.commitEndLsn, Number(message.commitTime)).pipe(
              Effect.flatMap((reset) => (reset ? Effect.fail(new Resnapshot()) : Effect.void)),
            );
      case "truncate":
        return Effect.sync(() => {
          truncated = true;
          pending = [];
        });
      default:
        return mapChange(tables, message).pipe(
          Effect.map((mapped) => {
            pending.push(...mapped);
          }),
        );
    }
  };

  return yield* session.events.pipe(
    Stream.runForEach(handle),
    Effect.as(false),
    Effect.catchTag("Resnapshot", () => Effect.succeed(true)),
  );
});
