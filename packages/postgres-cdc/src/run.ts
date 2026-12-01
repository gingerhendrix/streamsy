import { PgClient } from "@effect/sql-pg";
import { DurableState, isRetryableFault } from "@streamsy/core";
import {
  Array,
  Clock,
  Context,
  Duration,
  Effect,
  Fiber,
  Layer,
  Option,
  Predicate,
  Schedule,
  type Scope,
  type Stream,
  String,
  SubscriptionRef,
} from "effect";
import { adminLayer, PgAdmin } from "./admin.ts";
import { mapRow } from "./changes.ts";
import { consume, frontierRow } from "./consume.ts";
import { PostgresFault, postgresFault, type PostgresCdcError } from "./errors.ts";
import {
  resolve,
  tableName,
  type Collections,
  type Options,
  type Resolved,
  type Table,
} from "./options.ts";
import { CdcOutput, outputLayer, Slots, type Bound, type SlotRecord } from "./output.ts";
import { encodePosition, lsnHex } from "./position.ts";
import { ReplicationFeed, replicationLayer } from "./replication.ts";
import { snapshotLayer, SnapshotCopy } from "./snapshot.ts";

export interface Failure {
  /** Epoch milliseconds. */
  readonly at: number;
  readonly isRetryable: boolean;
  readonly tag: PostgresCdcError["_tag"];
  readonly message: string;
  /** The SQLSTATE of a `PostgresFault` that has one. */
  readonly sqlState?: string;
}

export interface Status {
  readonly state: "starting" | "snapshotting" | "streaming" | "retrying" | "failed";
  readonly generation: Option.Option<number>;
  /** End LSN of the last commit the output holds, as 16 hex digits. */
  readonly lsn: Option.Option<string>;
  readonly failure: Option.Option<Failure>;
}

export const initialStatus: Status = {
  state: "starting",
  generation: Option.none(),
  lsn: Option.none(),
  failure: Option.none(),
};

/** Where one loop reports its status. `layer` keeps it in a `SubscriptionRef`. */
export type StatusSink = (update: (status: Status) => Status) => Effect.Effect<void>;

const sortedNames = (tables: ReadonlyArray<Table>) =>
  Array.sort(Array.map(tables, tableName), String.Order);

/** One pass: inspect, resume or snapshot, then stream. `true` after a TRUNCATE. */
export const pass = Effect.fn("PostgresCdc.pass")(function* (resolved: Resolved, sink: StatusSink) {
  const admin = yield* PgAdmin;
  const feed = yield* ReplicationFeed;
  const output = yield* CdcOutput;
  const snapshots = yield* SnapshotCopy;
  const inspection = yield* admin.inspect;
  const previous = Option.getOrUndefined(yield* output.readRecord);
  const names = sortedNames(inspection.tables);

  const frontier =
    resolved.frontier === undefined
      ? undefined
      : { collection: resolved.frontier, source: resolved.source };

  const resume =
    previous?.phase === "streaming" &&
    inspection.slot !== undefined &&
    Array.makeEquivalence(String.Equivalence)(names, previous.tables);

  const data = yield* output.open;
  let saved: SlotRecord;

  if (resume && previous) {
    saved = previous;
  } else {
    const generation = (previous?.generation ?? 0) + 1;
    // Reserve this snapshot's generation before the slot changes. An interrupted
    // replacement must never leave a new slot beside an old streaming record.
    yield* output.writeRecord({
      slot: resolved.slot,
      generation,
      consistentPoint: "", // Intent only: no exported snapshot exists yet.
      phase: "snapshotting",
      tables: names,
    });

    if (inspection.slot) yield* admin.dropSlot;
    saved = yield* Effect.scoped(
      Effect.gen(function* () {
        const snapshot = yield* feed.exportSnapshot;

        const initial: SlotRecord = {
          slot: resolved.slot,
          generation,
          consistentPoint: snapshot.lsn,
          phase: "snapshotting",
          tables: names,
        };

        yield* output.writeRecord(initial);
        yield* sink((status) => ({
          ...status,
          state: "snapshotting",
          generation: Option.some(generation),
          lsn: Option.none(),
          failure: Option.none(),
        }));
        const start = encodePosition({ generation, lsn: snapshot.lsn, phase: 0 });
        yield* data.append(
          start,
          DurableState.changes(data.address, [DurableState.snapshotStart()], { offset: start }),
        );
        let page = 0;
        yield* snapshots.copy(
          snapshot,
          inspection.tables,
          Effect.fnUntraced(function* (table, rows) {
            const entries = [];

            for (const row of rows)
              entries.push(
                DurableState.upsert(
                  table.collection,
                  (yield* mapRow(table, row, table.types)).value,
                ),
              );

            const position = encodePosition({
              generation,
              lsn: snapshot.lsn,
              phase: 0,
              page: ++page,
            });

            if (!Array.isArrayNonEmpty(entries)) return;
            yield* data.append(
              position,
              DurableState.changes(data.address, entries, { offset: position }),
            );
          }),
        );

        const end = encodePosition({
          generation,
          lsn: snapshot.lsn,
          phase: 0,
          page: 0xffffffff,
        });

        // The frontier row closes the snapshot in the same append as snapshot-end.
        const closing: Array.NonEmptyReadonlyArray<DurableState.Entry<Collections>> = frontier
          ? [frontierRow(frontier, snapshot.lsn), DurableState.snapshotEnd()]
          : [DurableState.snapshotEnd()];

        yield* data.append(end, DurableState.changes(data.address, closing, { offset: end }));
        yield* sink((status) => ({ ...status, lsn: Option.some(lsnHex(snapshot.lsn)) }));

        return {
          slot: initial.slot,
          generation: initial.generation,
          consistentPoint: initial.consistentPoint,
          phase: "streaming" as const,
          tables: initial.tables,
        };
      }),
    );
    yield* output.writeRecord(saved);
  }

  const session = yield* feed.connect(
    (resume ? inspection.slot?.confirmed : undefined) ?? saved.consistentPoint,
  );

  yield* sink((status) => ({
    ...status,
    state: "streaming",
    generation: Option.some(saved.generation),
    failure: Option.none(),
  }));

  return yield* consume(session, data, inspection.tables, saved.generation, {
    maxTransactionChanges: resolved.maxTransactionChanges,
    frontier,
    beforeResetAck: (lsn) =>
      output.writeRecord({
        slot: saved.slot,
        generation: saved.generation,
        tables: saved.tables,
        phase: "snapshotting",
        consistentPoint: lsn,
      }),
    onCommit: (lsn) => sink((status) => ({ ...status, lsn: Option.some(lsnHex(lsn)) })),
  });
});

/** The retry rule. A `PostgresFault` carries its own classification. */
export const isRetryable = (error: PostgresCdcError) =>
  Predicate.isTagged(error, "PostgresFault") ? error.isRetryable : isRetryableFault(error);

const backoff = Schedule.exponential("200 millis").pipe(
  Schedule.modifyDelay(({ duration }) =>
    Effect.succeed(Duration.min(duration, Duration.seconds(30))),
  ),
  Schedule.jittered,
);

const streamEnded = new PostgresFault({
  operation: "stream",
  message: "The replication stream ended",
  isRetryable: true,
});

const failure = Effect.fnUntraced(function* (error: PostgresCdcError) {
  const failed: Failure = {
    at: yield* Clock.currentTimeMillis,
    isRetryable: isRetryable(error),
    tag: error._tag,
    message: error.message,
  };

  if (Predicate.isTagged(error, "PostgresFault") && error.sqlState !== undefined)
    return { ...failed, sqlState: error.sqlState };

  return failed;
});

/**
 * The connector's Postgres services for one pass. One `PgClient` serves the admin
 * queries and the snapshot copy. Its connection failure is a `PostgresFault`.
 */
export const passServices = (resolved: Resolved, data: Bound, slots: Bound) =>
  Layer.mergeAll(adminLayer(resolved), snapshotLayer(resolved)).pipe(
    Layer.provide(PgClient.layer({ url: resolved.url })),
    Layer.merge(replicationLayer(resolved)),
    Layer.merge(outputLayer(resolved, data, slots)),
  );

export type PassServices = PgAdmin | ReplicationFeed | CdcOutput | SnapshotCopy;

/**
 * Run passes until a failure that is not retried. A TRUNCATE starts the next pass at
 * once. A retryable failure reports `retrying` and waits on a jittered exponential
 * backoff from 200 ms to 30 s.
 */
export const loop = <R>(
  attempt: Effect.Effect<boolean, PostgresCdcError, R>,
  sink: StatusSink,
): Effect.Effect<never, PostgresCdcError, Exclude<R, Scope.Scope>> =>
  Effect.scoped(attempt).pipe(
    Effect.flatMap((resnapshot) => (resnapshot ? Effect.void : Effect.fail(streamEnded))),
    Effect.forever,
    Effect.tapError((error) =>
      Effect.gen(function* () {
        const failed = yield* failure(error);

        yield* sink((status) => ({
          ...status,
          state: failed.isRetryable ? "retrying" : "failed",
          failure: Option.some(failed),
        }));

        if (failed.isRetryable) yield* Effect.logWarning("PostgresCdc retrying", error);
      }),
    ),
    Effect.retry({ schedule: backoff, while: isRetryable }),
  );

export type MakeServices<E> = (
  resolved: Resolved,
  data: Bound,
  slots: Bound,
) => Layer.Layer<PassServices, E>;

export interface Interface {
  /** The current status. */
  readonly status: Effect.Effect<Status>;
  /** The current status, then each change. */
  readonly changes: Stream.Stream<Status>;
  /** Fails when the connector stops on a failure it does not retry. Never succeeds. */
  readonly await: Effect.Effect<never, PostgresCdcError>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@streamsy/postgres-cdc/PostgresCdc",
) {}

/** Resolve the options, bind the output and the slot record, then run the loop. */
export const start = <Self, C extends Collections, E>(
  options: Options<Self, C>,
  sink: SubscriptionRef.SubscriptionRef<Status>,
  services: MakeServices<E>,
): Effect.Effect<never, PostgresCdcError, Self | Slots> =>
  Effect.gen(function* () {
    // A bad option is a defect.
    const resolved = yield* Effect.sync(() => resolve(options));
    const data = yield* options.output.stream;
    const slots = yield* Slots;

    const attempt = Effect.gen(function* () {
      const context = yield* Layer.build(services(resolved, data, slots)).pipe(
        Effect.mapError((cause) => postgresFault("connect", cause)),
      );

      return yield* pass(resolved, (update) => SubscriptionRef.update(sink, update)).pipe(
        Effect.provideContext(context),
      );
    });

    return yield* loop(attempt, (update) => SubscriptionRef.update(sink, update));
  });

export const runWith = <Self, C extends Collections, E>(
  options: Options<Self, C>,
  services: MakeServices<E>,
) =>
  SubscriptionRef.make(initialStatus).pipe(
    Effect.flatMap((sink) => start(options, sink, services)),
  );

export const layerWith = <Self, C extends Collections, E>(
  options: Options<Self, C>,
  services: MakeServices<E>,
): Layer.Layer<Service, never, Self | Slots> =>
  Layer.effect(
    Service,
    Effect.gen(function* () {
      const sink = yield* SubscriptionRef.make(initialStatus);
      const fiber = yield* start(options, sink, services).pipe(Effect.forkScoped);

      return Service.of({
        status: SubscriptionRef.get(sink),
        changes: SubscriptionRef.changes(sink),
        await: Fiber.join(fiber),
      });
    }),
  );
