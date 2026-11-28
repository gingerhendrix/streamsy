import { DurableState, StreamAddress, isRetryableFault } from "@streamsy/core";
import {
  Array,
  Cause,
  Context,
  Duration,
  Effect,
  Layer,
  Predicate,
  Option,
  Schedule,
  Schema,
  Stream,
  String,
  SubscriptionRef,
} from "effect";

import { adminLayer, PgAdmin } from "./admin.ts";
import { mapChange, mapRow, rowKey, type Pending } from "./changes.ts";
import { collectionName, CdcConfig, tableName, type Table } from "./config.ts";
import { ReplicationDisconnected, TransactionTooLarge } from "./errors.ts";
import {
  CdcOutput,
  outputLayer,
  type DataOutput,
  type OutputError,
  type SlotStatus,
} from "./output.ts";
import { encodePosition, lsnValue } from "./position.ts";
import {
  replicationLayer,
  ReplicationFeed,
  type FeedSession,
  type Message,
} from "./replication.ts";
import { copySnapshot } from "./snapshot.ts";

export interface CdcStatus {
  readonly phase: "starting" | "snapshotting" | "streaming" | "retrying" | "failed";
  readonly error?: string;
}

export class PostgresCdc extends Context.Service<
  PostgresCdc,
  {
    readonly status: SubscriptionRef.SubscriptionRef<CdcStatus>;
  }
>()("@streamsy/postgres-cdc/PostgresCdc") {
  static layer(config: CdcConfig) {
    return cdcLayer(config).pipe(
      Layer.provide(adminLayer(config)),
      Layer.provide(replicationLayer(config)),
      Layer.provide(outputLayer(config)),
    );
  }
}

class Resnapshot extends Schema.TaggedError<Resnapshot, { readonly brand: unique symbol }>()(
  "Resnapshot",
  {},
) {}

// One consumer owns all transaction state. Returning from append is the sole authority for advancing ACK.
export const consume = Effect.fn("PostgresCdc.consume")(function* (
  session: FeedSession,
  output: DataOutput,
  tables: ReadonlyArray<Table>,
  generation: number,
  options: {
    readonly maxTransactionChanges?: number;
    readonly beforeResetAck?: (lsn: string) => Effect.Effect<void, OutputError>;
  } = {},
) {
  let xid = "";
  let pending: Pending[] = [];
  let truncated = false;
  const truncatedTables = new Set<string>();
  let changes = 0;
  let inTransaction = false;
  let durableLsn = session.startLsn ?? "0/0";
  const limit = options.maxTransactionChanges ?? 100000;

  return yield* session.events.pipe(
    Stream.runForEach(
      Effect.fn("PostgresCdc.message")(function* (message: Message) {
        if (
          message.tag === "insert" ||
          message.tag === "update" ||
          message.tag === "delete" ||
          message.tag === "truncate"
        ) {
          if (++changes > limit) return yield* new TransactionTooLarge({ txid: xid, limit });
        }

        switch (message.tag) {
          case "keepalive":
            if (message.respond) {
              const target =
                !inTransaction &&
                message.caughtUp &&
                lsnValue(message.walEnd) > lsnValue(durableLsn)
                  ? message.walEnd
                  : durableLsn;

              yield* session.acknowledge(target);
              durableLsn = target;
            }

            break;
          case "begin":
            inTransaction = true;
            // pg-logical-replication reads the protocol xid as a signed int32. Postgres transaction IDs are unsigned.
            xid = (message.xid >>> 0).toString();
            pending = [];
            truncated = false;
            truncatedTables.clear();
            changes = 0;
            break;
          case "commit": {
            if (message.commitEndLsn === null)
              return yield* new ReplicationDisconnected({ cause: "Commit missing end LSN" });
            const position = encodePosition({ generation, lsn: message.commitEndLsn, phase: 1 });
            const timestamp = new Date(Number(message.commitTime) / 1000).toISOString();

            if (output.tableOutputs) {
              for (const [collection, target] of output.tableOutputs) {
                const selected = Array.filter(pending, (item) => item.entry.type === collection);
                const reset = truncatedTables.has(collection);

                if (selected.length === 0 && !reset) continue;

                const tableChanges = Array.map(selected, (item) => ({
                  ...item.entry,
                  headers: { txid: xid, timestamp },
                }));

                yield* target.append(
                  position,
                  DurableState.changes(
                    target.address,
                    { offset: position },
                    reset ? [StreamAddress.reset(), ...tableChanges] : tableChanges,
                  ),
                  reset
                    ? [undefined, ...Array.map(selected, (item) => item.operation)]
                    : Array.map(selected, (item) => item.operation),
                );
              }
            } else {
              const entries = Array.map(pending, (item) => ({
                ...item.entry,
                headers: { txid: xid, timestamp },
              }));

              yield* output.append(
                position,
                DurableState.changes(
                  output.address,
                  { offset: position },
                  truncated ? [StreamAddress.reset()] : entries,
                ),
                Array.map(pending, (item) => item.operation),
              );
            }

            if (truncated) yield* options.beforeResetAck?.(message.commitEndLsn) ?? Effect.void;
            yield* session.acknowledge(message.commitEndLsn);
            durableLsn = message.commitEndLsn;
            inTransaction = false;

            if (truncated) return yield* new Resnapshot();
            pending = [];
            break;
          }

          case "truncate":
            if (output.tableOutputs) {
              for (const relation of message.relations) {
                const table = Option.getOrUndefined(
                  Array.findFirst(tables, (candidate) => candidate.oid === relation.relationOid),
                );

                if (!table) continue;
                const collection = collectionName(table);
                truncatedTables.add(collection);
                // Earlier writes to this table were erased by TRUNCATE; retain later writes.
                pending = Array.filter(pending, (item) => item.entry.type !== collection);
              }
            } else {
              truncated = true;
              pending = [];
            }

            break;
          default:
            pending.push(...(yield* mapChange(tables, message)));
            break;
        }
      }),
    ),
    Effect.as(false),
    Effect.catchTag("Resnapshot", () => Effect.succeed(true)),
  );
});

export const runOnce = Effect.fn("PostgresCdc.runOnce")(function* (
  config: CdcConfig,
  status: SubscriptionRef.SubscriptionRef<CdcStatus>,
) {
  const admin = yield* PgAdmin;
  const feed = yield* ReplicationFeed;
  const output = yield* CdcOutput;
  const inspection = yield* admin.inspect();
  const previous = yield* output.readStatus();
  const names = Array.sort(Array.map(inspection.tables, tableName), String.Order);

  const resume =
    previous?.phase === "streaming" &&
    inspection.slot !== undefined &&
    (previous.layout ?? "publication") === (config.layout ?? "publication") &&
    JSON.stringify(names) === JSON.stringify(previous.tables);

  const data = yield* output.open(inspection.tables);
  let saved: SlotStatus;

  if (resume && previous) {
    saved = previous;
  } else {
    const generation = (previous?.generation ?? 0) + 1;
    // Reserve this snapshot's generation before mutating the slot. An interrupted
    // replacement must never leave a new slot beside an old streaming status.
    yield* output.writeStatus({
      slot: config.slot,
      generation,
      consistentPoint: "", // Intent only: no exported snapshot exists yet.
      phase: "snapshotting",
      tables: names,
      layout: config.layout ?? "publication",
    });

    if (inspection.slot) yield* admin.dropSlot();
    saved = yield* Effect.scoped(
      Effect.gen(function* () {
        const snapshot = yield* feed.exportSnapshot();

        const initial: SlotStatus = {
          slot: config.slot,
          generation,
          consistentPoint: snapshot.lsn,
          phase: "snapshotting",
          tables: names,
          layout: config.layout ?? "publication",
        };

        yield* output.writeStatus(initial);
        yield* SubscriptionRef.set(status, { phase: "snapshotting" });
        const start = encodePosition({ generation, lsn: snapshot.lsn, phase: 0 });
        yield* data.append(
          start,
          DurableState.changes(data.address, { offset: start }, [StreamAddress.snapshotStart()]),
        );
        let page = 0;
        yield* copySnapshot(
          config,
          snapshot,
          inspection.tables,
          Effect.fn("PostgresCdc.snapshotPage")(function* (table, rows) {
            const entries = [];

            for (const row of rows) {
              const value = yield* mapRow(table, row);
              yield* rowKey(table, value);
              entries.push(DurableState.upsert(collectionName(table), value));
            }

            const position = encodePosition({
              generation,
              lsn: snapshot.lsn,
              phase: 0,
              page: ++page,
            });

            yield* data.append(
              position,
              DurableState.changes(data.address, { offset: position }, entries),
            );
          }),
        );

        const end = encodePosition({
          generation,
          lsn: snapshot.lsn,
          phase: 0,
          page: 0xffffffff,
        });

        yield* data.append(
          end,
          DurableState.changes(data.address, { offset: end }, [StreamAddress.snapshotEnd()]),
        );

        return {
          slot: initial.slot,
          generation: initial.generation,
          consistentPoint: initial.consistentPoint,
          tables: initial.tables,
          layout: initial.layout,
          phase: "streaming" as const,
        };
      }),
    );
    yield* output.writeStatus(saved);
  }

  const session = yield* feed.connect(
    (resume ? inspection.slot?.confirmed : undefined) ?? saved.consistentPoint,
  );

  yield* SubscriptionRef.set(status, { phase: "streaming" });

  return yield* consume(session, data, inspection.tables, saved.generation, {
    maxTransactionChanges: config.maxTransactionChanges,
    beforeResetAck: (lsn) =>
      output.writeStatus({
        slot: saved.slot,
        generation: saved.generation,
        tables: saved.tables,
        layout: saved.layout,
        phase: "snapshotting",
        consistentPoint: lsn,
      }),
  });
});

type RunError = Effect.Error<ReturnType<typeof runOnce>>;

const retryable = (error: RunError) =>
  Predicate.isTagged("ReplicationDisconnected")(error) ||
  Predicate.isTagged("PostgresUnavailable")(error) ||
  isRetryableFault(error);

export const cdcLayer = (config: CdcConfig) =>
  Layer.effect(
    PostgresCdc,
    Effect.gen(function* () {
      yield* Schema.decodeUnknownEffect(CdcConfig)(config);
      const status = yield* SubscriptionRef.make<CdcStatus>({ phase: "starting" });

      const backoff = Schedule.exponential("200 millis").pipe(
        Schedule.modifyDelay(({ duration }) =>
          Effect.succeed(Duration.min(duration, Duration.seconds(30))),
        ),
        Schedule.jittered,
      );

      yield* Effect.scoped(runOnce(config, status)).pipe(
        Effect.repeat({ while: (resnapshot) => resnapshot }),
        Effect.tapError((error) =>
          retryable(error)
            ? SubscriptionRef.set(status, {
                phase: "retrying",
                error: globalThis.String(error),
              }).pipe(Effect.andThen(Effect.logWarning("Postgres CDC retrying", error)))
            : Effect.void,
        ),
        Effect.retry({ schedule: backoff, while: retryable }),
        Effect.catchCause((cause) =>
          Cause.hasInterrupts(cause)
            ? Effect.failCause(cause)
            : SubscriptionRef.set(status, { phase: "failed", error: Cause.pretty(cause) }),
        ),
        Effect.forkScoped,
      );

      return PostgresCdc.of({ status });
    }),
  );

export type { CdcConfig, TableConfig } from "./config.ts";
