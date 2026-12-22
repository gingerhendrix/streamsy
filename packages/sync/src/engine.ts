import {
  DurableState,
  type InputOffset,
  isRetryableFault,
  Offset,
  type Streamsy,
} from "@streamsy/core";
import { bindDeclaration, resolveParams } from "@streamsy/core/internal";
import { Streams, StreamsReader } from "@streamsy/core/protocol";
import { View, type Input, type LocalInputChange, type LocalOutputChange } from "@streamsy/views";
import {
  Array,
  Cause,
  Clock,
  Context,
  Data,
  Deferred,
  Duration,
  Effect,
  Equal,
  Exit,
  Layer,
  Option,
  Predicate,
  PubSub,
  Record,
  Schedule,
  Schema,
  Scope,
  Semaphore,
  Stream,
} from "effect";
import { SecureRandom } from "effect/crypto";
import { type Entry, type EntryHandle, createEntry } from "./circuit.ts";
import { type Confirmation, confirmable, reachedAny, unknowable } from "./confirm.ts";
import {
  type EntryError,
  type MutateError,
  MutationOutcomeUnknown,
  MutationUnconfirmed,
  type ResultError,
  SyncClosed,
  SyncStreamFault,
} from "./errors.ts";
import type { Answer, Mutation, SendRetry } from "./mutation.ts";
import { difference, discard, type Pending, replay } from "./overlay.ts";
import { type Query, QueryInternals, type Result } from "./query.ts";
import { Replica, type ReplicaSource } from "./replica.ts";
import type { FailureRecord, Status, StreamStatus } from "./status.ts";
import { collectionKey, type KeyChange, type StateItem } from "./table.ts";

/** One published engine state. */
export interface Commit {
  readonly seq: number;
  /** The `EntryHandle.key` of each entry with a new result or failure. */
  readonly changed: ReadonlyArray<string>;
  /** The txids of the pending transactions, in log order. */
  readonly pending: ReadonlyArray<string>;
  /** Each replica's applied offset, `"-1"` until it has read its stream. */
  readonly offsets: Readonly<Record<string, InputOffset>>;
}

/** A commit with the transition's diagnostics, for `Instrumentation.onCommit`. */
export interface CommitDiagnostics extends Commit {
  /** The transition's cause, for example `server`, `online` or `apply <txid>`. */
  readonly cause: string;
  /** `performance.now()` at publish. */
  readonly at: number;
  /** The txids of pending transactions whose last replay updated a missing row. */
  readonly skipped: ReadonlyArray<string>;
  /** The number of keyed input changes the transition sent to circuits. */
  readonly written: number;
}

type ArgValues = Readonly<Record<string, unknown>>;

/** The service of `Sync.Engine`. A test can build a fake engine with `Layer.succeed(Sync.Engine, ...)`. */
export interface EngineService {
  readonly watch: <A extends ArgValues, B>(
    query: Query<A, B>,
    args: A,
  ) => Stream.Stream<Result<B>, EntryError | ResultError>;
  readonly entry: <A extends ArgValues, B>(
    query: Query<A, B>,
    args: A,
  ) => Effect.Effect<EntryHandle<B>, EntryError, Scope.Scope>;
  readonly mutate: <A, E, R>(
    mutation: Mutation<A, E, R>,
    args: A,
  ) => Effect.Effect<void, E | MutateError, Exclude<R, Scope.Scope>>;
  readonly status: Effect.Effect<Status>;
  /** The current status, then each status that differs from the last. */
  readonly statusChanges: Stream.Stream<Status>;
  readonly commits: Stream.Stream<Commit>;
}

export class Engine extends Context.Service<Engine, EngineService>()("@streamsy/sync/Engine") {}

/** Only the memory layers provide it, so `Sync.settled` does not compile against `Sync.layer`. */
export class MemoryHost extends Context.Service<
  MemoryHost,
  { readonly settled: Effect.Effect<void> }
>()("@streamsy/sync/testing/MemoryHost") {}

export interface Options<G extends Streamsy.Group = Streamsy.Group> {
  readonly streams: G;
  readonly retry?: {
    /** The default for mutations that set no `retry`. */
    readonly send?: SendRetry;
    /**
     * The schedule on which a follower retries a failed read of its stream. While it retries, the
     * stream is offline. Default: unbounded jittered exponential backoff from 200 ms, capped at
     * 30 seconds.
     */
    readonly follow?: Schedule.Schedule<unknown>;
  };
  /**
   * How long an entry with no holder stays open, so a new holder can reuse its result. A replica
   * that no open entry and no pending mutation uses stops its follower when the entry closes.
   * Default 0.
   */
  readonly linger?: Duration.Input;
  /**
   * How long a mutation waits for its confirmation after the answer, in wall-clock time. If a
   * held stream is offline when the limit arrives, a new limit starts when that stream is back.
   * The default for mutations that set no `confirmTimeout`. Default 30 seconds.
   * `Duration.infinity` waits with no limit.
   */
  readonly confirmTimeout?: Duration.Input;
}

export interface TransitionStat {
  readonly cause: string;
  readonly server: number;
  readonly frontierRows: number;
  readonly confirmed: number;
  readonly segmentsDropped: number;
  readonly replayed: number;
  readonly suppressed: number;
  readonly written: number;
  readonly compensating: number;
  readonly circuitsRun: number;
  readonly outputChanges: number;
  readonly ms: number;
  readonly lockMs: number;
  readonly circuitMs: number;
  readonly replayMs: number;
  readonly differenceMs: number;
  readonly publishMs: number;
}

/**
 * Join the batches up to the first one that is up to date into one batch, and pass the rest on.
 * A replica that reads its stream again applies the catch-up in one transition, so no reader
 * sees the rows of a part of the head, such as a snapshot before its `snapshot-end`.
 */
const caughtUpAtOnce = <A, E, R>(
  batches: Stream.Stream<Streams.Batch<A>, E, R>,
): Stream.Stream<Streams.Batch<A>, E, R> =>
  Stream.suspend(() => {
    let held: Streams.Batch<A> | undefined;
    let joined = false;

    return Stream.flatMap(batches, (batch) => {
      if (joined) return Stream.make(batch);

      const next =
        held === undefined ? batch : { ...batch, items: [...held.items, ...batch.items] };

      if (!next.upToDate && !next.closed) {
        held = next;

        return Stream.empty;
      }

      joined = true;
      held = undefined;

      return Stream.make(next);
    });
  });

export interface Instrumentation {
  readonly onCommit?: (commit: CommitDiagnostics) => void;
  readonly onTransition?: (stat: TransitionStat) => void;
  readonly onSeed?: (seed: {
    readonly entry: string;
    readonly ms: number;
    readonly rows: number;
    readonly outputs: number;
  }) => void;
  /**
   * Wrap a replica's follower. Build on `source.follow`: its catch-up reads mark an empty
   * stream caught up.
   */
  readonly follow?: (source: ReplicaSource) => ReplicaSource["follow"];
  /**
   * An optimistic function threw in a replay, after its first run succeeded. Its run contributed
   * no writes. Called once for each transaction, with the value that the first throwing replay
   * threw.
   */
  readonly onOptimisticFailure?: (failure: {
    readonly txid: string;
    readonly mutation: string;
    readonly cause: unknown;
  }) => void;
}

type Event = Data.TaggedEnum<{
  Server: { readonly replica: Replica; readonly batch: Streams.Batch<StateItem> };
  Ready: { readonly replica: Replica; readonly offset: Offset };
  Connectivity: { readonly replica: Replica; readonly online: boolean };
  Lost: { readonly replica: Replica; readonly failure: Cause.Cause<SyncStreamFault> };
  /** The follower ended without an error and without a closed batch. */
  Ended: { readonly replica: Replica };
  Start: { readonly tx: Pending };
  Answer: { readonly tx: Pending; readonly confirmations: ReadonlyArray<Confirmation> };
  Failed: {
    readonly tx: Pending;
    readonly settle: Effect.Effect<void>;
    /** Recorded in `lastFailure`. */
    readonly failure?: MutationOutcomeUnknown;
  };
  Unknown: { readonly tx: Pending };
  /** The confirmation deadline of a transaction passed. */
  Expired: { readonly tx: Pending };
  Open: { readonly entry: Entry };
  Close: { readonly entry: Entry; readonly lease: number };
}>;

const events = Data.taggedEnum<Event>();

const causeOf = events.$match({
  Server: () => "server",
  Ready: () => "empty stream",
  Connectivity: ({ online }) => (online ? "online" : "offline"),
  Lost: () => "follower failure",
  Ended: () => "stream closed",
  Start: ({ tx }) => `apply ${tx.txid}`,
  Answer: ({ tx }) => `accepted ${tx.txid}`,
  Failed: ({ tx }) => `reject ${tx.txid}`,
  Unknown: ({ tx }) => `unknown ${tx.txid}`,
  Expired: ({ tx }) => `unconfirmed ${tx.txid}`,
  Open: () => "open",
  Close: () => "close",
});

const defaultSendRetry = Schedule.max([Schedule.exponential("100 millis"), Schedule.recurs(5)]);

const defaultConfirmTimeout = Duration.seconds(30);

// Match the Streams.follow default for the initial head read as well.
const capFollowDelay = Schedule.modifyDelay(({ duration }: { duration: Duration.Duration }) =>
  Effect.succeed(Duration.millis(Math.min(30_000, Duration.toMillis(duration)))),
);

const defaultFollowRetry = Schedule.exponential("200 millis").pipe(
  capFollowDelay,
  Schedule.jittered,
  capFollowDelay,
);

/** A wiring mistake that only a code change fixes, so a defect. */
const missingState = (state: Input) =>
  new RangeError(`State ${state.key} is missing from Sync.layer: add it to the streams group`);

type Recorded = FailureRecord["error"];

const confirmationsOf = (answer: Answer): ReadonlyArray<Confirmation> =>
  answer === undefined ? [] : "stream" in answer || "txid" in answer ? [answer] : answer;

// A transaction can match a seen txid only while it has no answer, or when its answer names
// that txid, and only for a txid seen since it started.
const matches = (tx: Pending, txid: string, stamp: number) =>
  stamp >= tx.epoch &&
  (tx.confirmations === undefined ||
    Array.some(
      tx.confirmations,
      (confirmation) => Predicate.isTagged(confirmation, "Txid") && confirmation.txid === txid,
    ));

// An open entry whose replicas have caught up has its first result or its failure.
const answered = (entry: Entry) =>
  !entry.ready || entry.snapshot !== undefined || entry.failure !== undefined;

// The replicas on which a transaction still holds a segment.
const held = (tx: Pending) => Array.filter([...tx.reads], (id) => !tx.dropped.has(id));

const streamStatus = (replica: Replica): StreamStatus => {
  // A defect that ended the follower is not a `SyncStreamFault`, so it leaves `failure` unset.
  const failure =
    replica.failure === undefined ? Option.none() : Cause.findErrorOption(replica.failure);

  return {
    id: replica.id,
    offset: replica.table.offset,
    caughtUp: replica.caughtUp,
    online: replica.online,
    closed: replica.closed,
    failure: Option.getOrUndefined(failure),
  };
};

const stop = (fiber: { readonly interruptUnsafe: () => void } | undefined) => {
  // Waiting for exit here would deadlock a fiber waiting for the transition lock.
  fiber?.interruptUnsafe();
};

export const makeEngine = Effect.fn("Sync.makeEngine")(function* <G extends Streamsy.Group>(
  options: Options<G>,
  diagnostics?: Instrumentation,
  settleAtHead = false,
) {
  const context = yield* Effect.context<Streamsy.Services<G>>();
  const scope = yield* Scope.Scope;
  // Keep the workers' finalizer ahead of the host's even if the caller
  // supplied a scope that closes its own finalizers in parallel.
  const lifetime = yield* Scope.fork(scope, "sequential");
  const host = yield* Scope.provide(View.localHost, lifetime);
  const workers = yield* Scope.make("parallel");
  const lock = yield* Semaphore.make(1);
  const commits = yield* PubSub.unbounded<Commit>();
  const statuses = yield* PubSub.unbounded<Status>();
  const progress = settleAtHead ? yield* PubSub.sliding<void>(1) : undefined;
  const linger = Duration.fromInputUnsafe(options.linger ?? 0);
  const waitForLinger = Duration.isZero(linger) ? Effect.yieldNow : Effect.sleep(linger);
  const sendRetry = options.retry?.send;
  const confirmTimeout = Duration.fromInputUnsafe(options.confirmTimeout ?? defaultConfirmTimeout);
  const followRetry = options.retry?.follow ?? defaultFollowRetry;
  const wires = new Map<string, Streamsy.Any["Service"]>();
  const replicas = new Map<string, Replica>();
  const entries = new Map<string, Entry>();

  let pending: Pending[] = [];
  let lastFailure: FailureRecord | undefined;
  let latest: CommitDiagnostics | undefined;
  let sequence = 0;
  let epoch = 0;
  let entryId = 0;
  let closed = false;

  for (const state of options.streams.streams) {
    const service = Context.getOption(context, state);

    if (Option.isSome(service)) wires.set(state.key, service.value);
  }

  const offsets = () =>
    Record.fromEntries(Array.map([...replicas], ([id, r]) => [id, r.table.offset] as const));

  const isOnline = () => {
    for (const replica of replicas.values()) if (!replica.online) return false;

    return true;
  };

  const readStatus = (): Status => ({
    online: isOnline(),
    streams: Array.map([...replicas.values()], streamStatus),
    pending: Array.map(pending, (tx) => ({
      txid: tx.txid,
      mutation: tx.mutation,
      state: tx.state,
      startedAt: tx.started,
      sentAt: tx.sentAt,
    })),
    lastFailure,
  });

  // The status that `status` returns. Only code that holds the transition lock replaces it, and
  // only when it differs, so two reads between commits return the same value.
  let current = readStatus();

  const refreshStatus = Effect.suspend(() => {
    const next = readStatus();

    if (Equal.equals(next, current)) return Effect.void;

    current = next;

    return PubSub.publish(statuses, next);
  });

  const setOnline = (replica: Replica, online: boolean) =>
    Effect.suspend(() =>
      replica.online === online
        ? Effect.void
        : transition(events.Connectivity({ replica, online })),
    );

  const observeRead = <A, E>(replica: Replica, read: Effect.Effect<A, E>) =>
    read.pipe(
      Effect.tap(() => setOnline(replica, true)),
      Effect.tapError((error) =>
        isRetryableFault(error) ? setOnline(replica, false) : Effect.void,
      ),
    );

  // A pending transaction keeps every replica it reads, also after its segment there dropped.
  // Its replays read that replica's rows until the transaction settles.
  const usingReplica = (replica: Replica) =>
    Array.some([...entries.values()], (entry) => entry.sources.has(replica)) ||
    Array.some(pending, (tx) => tx.reads.has(replica.id));

  const locate = (state: Input, params: ArgValues) => {
    const address = bindDeclaration(state, params);
    const registered = replicas.get(address.id);

    // A replica whose follower ended stays registered for the entries that hold it
    // until the next acquire, which replaces it with a new replica and follower.
    if (registered !== undefined && registered.failure === undefined) return registered;

    if (registered !== undefined) replicas.delete(registered.id);

    const service = wires.get(state.key);

    // entry() checks first. Inside optimistic, the throw is a defect on the mutate caller.
    if (service === undefined) throw missingState(state);

    const wire = service.wire;

    const source: ReplicaSource = {
      state,
      id: address.id,
      head: wire.head(address.id),
      // Wrap the individual reads so even successful empty long polls restore online.
      // Streams.follow keeps the read offset and cursor across its own retries.
      follow: Stream.unwrap(
        Effect.sync(() =>
          Streams.follow(address, { retry: followRetry }).pipe(
            Stream.provideService(StreamsReader, {
              head: wire.head,
              read: (id, readOptions) =>
                observeRead(replica, wire.read(id, readOptions)).pipe(
                  // Streams.follow yields no batch for a page with no messages, so an
                  // empty stream would never catch up. Offsets are opaque, so the
                  // empty read is the only portable sign of an empty stream.
                  Effect.tap((result) =>
                    result.messages.length === 0 && result.upToDate && !replica.caughtUp
                      ? transition(events.Ready({ replica, offset: result.nextOffset }))
                      : Effect.void,
                  ),
                ),
              readNext: (id, readOptions) => observeRead(replica, wire.readNext(id, readOptions)),
            }),
          ),
        ),
      ),
    };

    const replica = new Replica(source);
    replicas.set(replica.id, replica);

    return replica;
  };

  const matchable = (txid: string, stamp: number) =>
    Array.some(pending, (tx) => matches(tx, txid, stamp));

  const lockTransition = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    lock.withPermit(Effect.uninterruptible(effect));

  const transition = (event: Event): Effect.Effect<void> =>
    Effect.suspend(() => {
      const queuedAt = diagnostics === undefined ? 0 : performance.now();

      return lockTransition(perform(event, queuedAt));
    });

  const follow = (replica: Replica): Effect.Effect<void> =>
    Effect.gen(function* () {
      // A missing stream fails here, so the replica is lost before the first read.
      yield* observeRead(replica, replica.source.head).pipe(
        Effect.retry({ schedule: followRetry, while: isRetryableFault }),
      );

      const batches = diagnostics?.follow?.(replica.source) ?? replica.source.follow;

      // A trim or compact below the replica's offset fails the read with `OffsetGone`. The
      // follower then starts again from "-1" on the same replica (`REF-2gjr5p`). The head of a
      // State stream is a snapshot, and its `snapshot-end` drops the rows that it does not hold.
      // Each trim or compact moves the trim point forward, so the same trim point twice ends the
      // follower.
      const run = (earliest: string | undefined): Effect.Effect<void, Streams.FollowFailure> =>
        (earliest === undefined ? batches : caughtUpAtOnce(batches)).pipe(
          Stream.runForEach((batch) => transition(events.Server({ replica, batch }))),
          Effect.catchTag("OffsetGone", (gone) =>
            gone.earliest === earliest
              ? Effect.fail(gone)
              : Effect.logInfo(`Sync follower for ${replica.id} reads again from the start`).pipe(
                  Effect.andThen(Effect.suspend(() => run(gone.earliest))),
                ),
          ),
        );

      yield* run(undefined);

      // `Streams.follow` ends after the closed batch, which closed the replica already. Any
      // other end without an error comes from an `Instrumentation.follow` wrapper.
      yield* transition(events.Ended({ replica }));
    }).pipe(
      Effect.catchCause((cause) => {
        if (Cause.hasInterruptsOnly(cause)) return Effect.void;

        const error = Cause.findErrorOption(cause);

        // A typed error becomes the replica's SyncStreamFault. A defect stays a defect for the
        // entries and mutations on this replica, and the engine logs it and keeps running.
        const failure =
          Cause.hasDies(cause) || Option.isNone(error)
            ? Cause.die(Cause.squash(cause))
            : Cause.fail(new SyncStreamFault({ stream: replica.id, reason: error.value }));

        return Effect.all([
          Cause.hasFails(failure)
            ? Effect.void
            : Effect.logError(`Sync follower for ${replica.id} died`, cause),
          setOnline(replica, false),
          transition(events.Lost({ replica, failure })),
        ]).pipe(Effect.asVoid);
      }),
    );

  const maintain = Effect.gen(function* () {
    for (const entry of entries.values()) {
      if (
        entry.opening ||
        entry.circuit !== undefined ||
        entry.failure !== undefined ||
        !entry.ready
      )
        continue;

      entry.opening = true;
      yield* Effect.forkIn(transition(events.Open({ entry })), workers);
    }

    for (const replica of replicas.values())
      if (replica.follower === undefined)
        replica.follower = yield* Effect.forkIn(follow(replica), workers);
  });

  // The transition that removes a replica's last user also stops its follower. The entry's
  // own `linger` is the only wait, so no second timer runs here.
  const dropUnused = () => {
    for (const replica of replicas.values())
      if (!usingReplica(replica)) {
        replicas.delete(replica.id);
        stop(replica.follower);
      }
  };

  const heldOffline = (tx: Pending) =>
    Array.some(held(tx), (id) => replicas.get(id)?.online === false);

  // A deadline starts at the answer. An overdue transaction gets a new one once it holds no
  // offline replica.
  const startDeadline = (tx: Pending) =>
    Effect.gen(function* () {
      tx.overdue = false;

      if (!Duration.isFinite(tx.confirmTimeout)) return;

      tx.timer = yield* Effect.forkIn(
        Effect.andThen(Effect.sleep(tx.confirmTimeout), transition(events.Expired({ tx }))),
        workers,
      );
    });

  const perform = Effect.fnUntraced(function* (event: Event, queuedAt: number) {
    if (closed) return;

    if ("replica" in event && replicas.get(event.replica.id) !== event.replica) return;

    if ("entry" in event && entries.get(event.entry.key) !== event.entry) return;

    const t0 = diagnostics === undefined ? 0 : performance.now();
    const onlineBefore = isOnline();
    // A transition records one failure at most, the first it meets.
    let recorded: Pick<FailureRecord, "error" | "query"> | undefined;

    const record = (error: Recorded, query?: string) => {
      recorded ??= { error, query };
    };

    const before = offsets();
    const pendingBefore = Array.map(pending, (tx) => tx.txid);
    const txsBefore = pending;
    const changed = new Map<string, KeyChange>();
    const failedEntries = new Set<Entry>();
    const removed: Pending[] = [];
    const failed: Effect.Effect<void>[] = [];
    let replayFrom = pending.length;
    let server = 0;
    let frontierRows = 0;
    let cleared = false;
    let segmentsDropped = 0;
    let confirmed = 0;
    let replayed = 0;
    let suppressed = 0;
    let compensating = 0;
    let written = 0;
    let circuitsRun = 0;
    let outputChanges = 0;
    let publishMs = 0;
    let statusChanged = false;
    let opening: Entry | undefined;
    let closing: Entry | undefined;
    let awaiting: Pending | undefined;
    const stamp = ++epoch;

    // 1. Apply confirmed changes. A frontier is only input to confirmation.
    if (events.$is("Server")(event)) {
      const { replica, batch } = event;
      const applied = replica.table.apply(batch.items, batch.offset);
      cleared = applied.cleared;

      // A reset or a complete snapshot replaced the rows that these transactions ran on, and it
      // can hide their confirmations. An accepted one settles in the confirmation pass below. One
      // in flight stays in the log, with no rows, until its answer.
      if (cleared)
        for (const [index, tx] of pending.entries()) {
          if (!tx.touched.has(replica.id)) continue;

          segmentsDropped += held(tx).length;
          discard(tx);
          replayFrom = Math.min(replayFrom, index);
        }

      replica.caughtUp ||= batch.upToDate;

      // The closed batch is the last. The replica holds the final rows, so it is caught up.
      if (batch.closed && !replica.closed) {
        replica.closed = true;
        replica.caughtUp = true;
        statusChanged = true;
      }

      if (pending.length > 0)
        for (const item of batch.items)
          if (
            DurableState.isChange(item) &&
            item.headers.txid !== undefined &&
            matchable(item.headers.txid, stamp)
          )
            replica.seen.set(item.headers.txid, stamp);

      for (const key of applied.changes)
        if (key.type === replica.frontier) frontierRows++;
        else {
          changed.set(collectionKey(key.type, key.key), key);
          server++;
        }
    } else if (events.$is("Ready")(event) && !event.replica.caughtUp) {
      event.replica.table.apply([], event.offset);
      event.replica.caughtUp = true;
    } else if (events.$is("Ended")(event) && !event.replica.closed) {
      event.replica.closed = true;
      event.replica.caughtUp = true;
      statusChanged = true;
    }

    // 2. Confirm existing segments, then apply the event's own edit.
    // A transaction is confirmable when each confirmation is reached on one or more of its
    // replicas. A written segment then drops once its replica reached one or more of them, and a
    // segment that was only read drops at once. A `void` answer has no confirmations.
    const confirm = (tx: Pending, index: number) => {
      const confirmations = tx.confirmations;

      if (confirmations === undefined) return true;

      for (const id of tx.reads) {
        if (tx.dropped.has(id)) continue;
        const replica = replicas.get(id);
        const wrote = (tx.writes.get(id)?.size ?? 0) > 0;

        const missing =
          replica !== undefined && wrote ? unknowable(replica, confirmations) : undefined;

        // The mistake is in the State declaration or the server's answer, and it repeats on
        // every run of the mutation, so it is a defect on the mutate caller.
        if (replica !== undefined && missing !== undefined) {
          const defect = new Error(
            `Mutation ${tx.mutation} answered a token for ${Array.join(missing, ", ")}, ` +
              `which ${replica.id} cannot confirm: State ${replica.source.state.key} ` +
              `declares no Frontier.collection`,
          );

          failed.push(tx.fail(Cause.die(defect)));
          replayFrom = Math.min(replayFrom, index);

          return false;
        }
      }

      const own: Replica[] = [];

      for (const id of tx.reads) {
        const replica = replicas.get(id);

        if (replica !== undefined) own.push(replica);
      }

      // A transaction with no reads holds no segment, so it has nothing to reconcile and is
      // confirmable at once.
      if (tx.reads.size > 0 && !confirmable(tx.reached, own, confirmations, tx.epoch)) return true;

      let keep = false;

      for (const id of tx.reads) {
        if (tx.dropped.has(id)) continue;
        const replica = replicas.get(id);
        const wrote = (tx.writes.get(id)?.size ?? 0) > 0;

        if (replica !== undefined && (!wrote || reachedAny(replica, confirmations, tx.epoch))) {
          tx.dropped.add(id);
          segmentsDropped++;
          replayFrom = Math.min(replayFrom, index);
        } else keep = true;
      }

      if (keep) return true;

      removed.push(tx);
      confirmed++;
      replayFrom = Math.min(replayFrom, index);

      return false;
    };

    pending = Array.filter(pending, confirm);

    // The server accepted the write, and its confirmation did not reach the held replicas.
    const unconfirmed = (tx: Pending, index: number) => {
      const error = new MutationUnconfirmed({
        mutation: tx.mutation,
        txid: tx.txid,
        streams: held(tx),
      });

      failed.push(tx.fail(Cause.fail(error)));
      record(error);
      replayFrom = Math.min(replayFrom, index);
    };

    if (events.$is("Start")(event)) {
      // The first run, before the transaction joins the log. A throw adds nothing, and `start`
      // fails the mutation without sending it.
      const { tx } = event;
      replay(tx, pending, locate);
      replayed++;

      if (tx.thrown === undefined) {
        tx.epoch = stamp;

        // The first run is current unless an earlier transaction replays in this transition.
        if (replayFrom >= pending.length) replayFrom = pending.length + 1;

        pending.push(tx);
      }
    } else if (
      events.$is("Answer")(event) ||
      events.$is("Failed")(event) ||
      events.$is("Unknown")(event)
    ) {
      const index = pending.indexOf(event.tx);

      if (index >= 0) {
        if (events.$is("Answer")(event)) {
          event.tx.confirmations = event.confirmations;
          event.tx.sentAt = yield* Clock.currentTimeMillis;
          statusChanged = true;
          event.tx.state = "sent";

          if (confirm(event.tx, index)) awaiting = event.tx;
          else pending.splice(index, 1);
        } else if (events.$is("Unknown")(event)) {
          statusChanged = event.tx.state !== "unknown";
          event.tx.state = "unknown";
        } else {
          replayFrom = Math.min(replayFrom, index);
          pending.splice(index, 1);
          failed.push(event.settle);

          if (event.failure !== undefined) record(event.failure);
        }
      }
    } else if (events.$is("Connectivity")(event)) {
      event.replica.online = event.online;
      // `StreamStatus.online` changes even when `Status.online` does not.
      statusChanged = true;
    } else if (events.$is("Expired")(event)) {
      const { tx } = event;
      // This transition runs on the timer's own fiber, which must not interrupt itself.
      tx.timer = undefined;
      const index = pending.indexOf(tx);

      // The deadline does not pass while a held replica is offline.
      if (index >= 0 && heldOffline(tx)) tx.overdue = true;
      else if (index >= 0) {
        pending.splice(index, 1);
        unconfirmed(tx, index);
      }
    } else if (events.$is("Lost")(event)) {
      const { replica, failure } = event;
      replica.failure = failure;

      // A defect is not a recorded failure.
      const fault = Cause.findErrorOption(failure);

      if (Option.isSome(fault)) record(fault.value);

      // A segment on this replica can no longer confirm, so its transaction fails.
      pending = Array.filter(pending, (tx, index) => {
        if (!tx.reads.has(replica.id) || tx.dropped.has(replica.id)) return true;

        failed.push(tx.fail(failure));
        replayFrom = Math.min(replayFrom, index);

        return false;
      });

      for (const entry of entries.values())
        if (entry.sources.has(replica) && entry.failure === undefined) {
          entry.failure = failure;
          failedEntries.add(entry);
        }
    } else if (events.$is("Open")(event)) {
      if (event.entry.failure === undefined) opening = event.entry;
    } else if (events.$is("Close")(event)) {
      if (event.entry.refs === 0 && event.entry.lease === event.lease) closing = event.entry;
    }

    // A written segment on a closed replica that has reached none of the confirmations can never
    // drop. A transaction that has its answer fails now. One still sending gets its confirmation
    // pass when its answer arrives. A segment that was only read, or whose replica reached a
    // confirmation, waits for the transaction to become confirmable on its other replicas.
    pending = Array.filter(pending, (tx, index) => {
      const confirmations = tx.confirmations;

      if (
        confirmations === undefined ||
        !Array.some(held(tx), (id) => {
          const replica = replicas.get(id);

          return (
            replica?.closed === true &&
            (tx.writes.get(id)?.size ?? 0) > 0 &&
            !reachedAny(replica, confirmations, tx.epoch)
          );
        })
      )
        return true;

      unconfirmed(tx, index);

      return false;
    });

    if (awaiting !== undefined && pending.includes(awaiting)) yield* startDeadline(awaiting);

    // An overdue transaction gets a new deadline once no replica it holds is offline. That
    // happens when its offline replicas are back, or when their segments drop.
    for (const tx of pending)
      if (tx.overdue && tx.timer === undefined && !heldOffline(tx)) yield* startDeadline(tx);

    // 3. Replay starting at the first transaction affected by the event.
    const replayAt = diagnostics === undefined ? 0 : performance.now();
    const serverReplica = events.$is("Server")(event) ? event.replica : undefined;
    const rowsChanged = serverReplica !== undefined && (cleared || changed.size > 0);

    if (rowsChanged)
      for (let i = 0; i < replayFrom; i++) {
        if (pending[i]?.reads.has(serverReplica.id) !== true) continue;
        replayFrom = i;
        break;
      }

    for (let i = replayFrom; i < pending.length; i++) {
      const tx = pending[i]!;
      replay(tx, pending.slice(0, i), locate);
      replayed++;

      // The request has left, so a replay that throws cannot stop the write. It contributes no
      // writes, and the engine reports it once for each transaction.
      if (tx.thrown === undefined || tx.reported) continue;

      tx.reported = true;

      yield* Effect.logError(
        `Optimistic update for mutation ${tx.mutation} (txid ${tx.txid}) threw in a replay`,
        tx.thrown.cause,
      );

      diagnostics?.onOptimisticFailure?.({
        txid: tx.txid,
        mutation: tx.mutation,
        cause: tx.thrown.cause,
      });
    }

    // 4. Compute the keyed difference against each replica's visible rows.
    const differenceAt = diagnostics === undefined ? 0 : performance.now();
    const overlayRebuilt = replayed > 0 || removed.length > 0 || failed.length > 0;
    const changes = new Map<Replica, ReadonlyArray<LocalInputChange>>();

    for (const replica of replicas.values()) {
      if ((!rowsChanged || replica !== serverReplica) && !overlayRebuilt) continue;

      const delta = difference(
        replica,
        pending,
        replica === serverReplica ? changed : new Map(),
        replica === serverReplica && cleared,
      );

      suppressed += delta.suppressed;
      compensating += delta.compensating;
      written += delta.changes.length;

      if (delta.changes.length > 0) changes.set(replica, delta.changes);
    }

    // 5. All circuit calls in this transition share one host draft.
    const circuitAt = diagnostics === undefined ? 0 : performance.now();
    const outputs = new Map<Entry, ReadonlyArray<LocalOutputChange>>();
    const work = new Map<Entry, LocalInputChange[]>();

    for (const entry of entries.values()) {
      if (entry.circuit === undefined || entry === closing || entry.failure !== undefined) continue;

      const input: LocalInputChange[] = [];

      for (const [replica, collections] of entry.sources)
        for (const change of changes.get(replica) ?? [])
          if (collections.has(change.collection)) input.push(change);

      if (input.length > 0) work.set(entry, input);
    }

    if (opening !== undefined || closing !== undefined || failedEntries.size > 0 || work.size > 0)
      yield* host.transaction(
        Effect.gen(function* () {
          if (closing !== undefined) yield* closing.close();

          for (const entry of failedEntries) yield* entry.close();

          if (opening !== undefined) {
            const start = diagnostics === undefined ? 0 : performance.now();
            const seeded = yield* opening.open();

            if (opening.failure !== undefined) failedEntries.add(opening);

            diagnostics?.onSeed?.({ entry: opening.key, ms: performance.now() - start, ...seeded });
          }

          for (const [entry, input] of work) {
            const delta = yield* entry.apply(input);
            circuitsRun++;

            if (entry.failure !== undefined) failedEntries.add(entry);

            if (delta.length === 0) continue;

            outputChanges += delta.length;
            outputs.set(entry, delta);
          }
        }),
      );

    const circuitMs = diagnostics === undefined ? 0 : performance.now() - circuitAt;

    if (closing !== undefined) entries.delete(closing.key);

    const updated: Entry[] = [];

    for (const entry of entries.values())
      if (entry.refresh(pending, outputs.get(entry))) updated.push(entry);

    for (const entry of failedEntries) {
      entry.snapshot = undefined;

      // A query's own data fault names the query. A replica's fault is recorded by `Lost`.
      const fault =
        entry.failure === undefined ? Option.none() : Cause.findErrorOption(entry.failure);

      if (Option.isSome(fault) && Predicate.isTagged(fault.value, "ViewDataFault"))
        record(fault.value, entry.identity.name);
    }

    dropUnused();

    // A transaction that ended needs no deadline.
    for (const tx of txsBefore)
      if (tx.timer !== undefined && !pending.includes(tx)) {
        stop(tx.timer);
        tx.timer = undefined;
      }

    // 6. Publish after the draft commits, before completing removed mutations.
    const changedEntries = Array.map([...updated, ...failedEntries], (entry) => entry.key);
    const after = offsets();
    const pendingNow = Array.map(pending, (tx) => tx.txid);
    const ms = diagnostics === undefined ? 0 : performance.now() - t0;
    const publishAt = diagnostics === undefined ? 0 : performance.now();

    // A recorded failure forces the commit below, so its `seq` is the next one. Record it before
    // the entries publish, so a reader that wakes on a failed result sees it in `status`.
    if (recorded !== undefined)
      lastFailure = { seq: sequence + 1, at: yield* Clock.currentTimeMillis, ...recorded };

    // Every field of the status is final here. Refresh it before anything publishes, so a reader
    // that wakes on a result or a commit sees it. A transition without a commit can still change
    // a stream's status, for example `caughtUp` on an empty batch.
    yield* refreshStatus;

    for (const entry of updated) yield* entry.publish();

    for (const entry of failedEntries) yield* entry.publish();

    if (closing !== undefined) {
      closing.snapshot = undefined;
      yield* closing.publish(true);
    }

    const online = isOnline();
    const onlineChanged = onlineBefore !== online;
    const cause = onlineChanged ? (online ? "online" : "offline") : causeOf(event);

    if (
      changedEntries.length > 0 ||
      onlineChanged ||
      statusChanged ||
      recorded !== undefined ||
      !Equal.equals(before, after) ||
      !Equal.equals(pendingBefore, pendingNow)
    ) {
      const commit: Commit = {
        seq: ++sequence,
        changed: changedEntries,
        pending: pendingNow,
        offsets: after,
      };

      latest = {
        ...commit,
        cause,
        at: performance.now(),
        skipped: Array.map(
          Array.filter(pending, (tx) => tx.skipped),
          (tx) => tx.txid,
        ),
        written,
      };

      yield* PubSub.publish(commits, commit);
      diagnostics?.onCommit?.(latest);
      publishMs = diagnostics === undefined ? 0 : performance.now() - publishAt;
    }

    diagnostics?.onTransition?.({
      cause,
      server,
      frontierRows,
      confirmed,
      segmentsDropped,
      replayed,
      suppressed,
      written,
      compensating,
      circuitsRun,
      outputChanges,
      ms,
      lockMs: t0 - queuedAt,
      circuitMs,
      replayMs: differenceAt - replayAt,
      differenceMs: circuitAt - differenceAt,
      publishMs,
    });

    for (const tx of removed) yield* tx.settle;

    for (const settle of failed) yield* settle;

    // An answer or a settled transaction can leave a seen txid that no transaction can match.
    if (removed.length > 0 || failed.length > 0 || events.$is("Answer")(event))
      for (const replica of replicas.values())
        for (const [txid, seen] of replica.seen)
          if (!matchable(txid, seen)) replica.seen.delete(txid);

    yield* maintain;

    if (progress !== undefined) yield* PubSub.publish(progress, undefined);
  });

  const entry: EngineService["entry"] = Effect.fn("Sync.entry")(function* (query, args) {
    type Rows = typeof query extends Query<infer _A, infer B> ? B : never;

    const acquire = lockTransition(
      Effect.gen(function* () {
        if (closed) return yield* new SyncClosed();

        const values = Record.map(query.args, (_codec, key) => args[key]);

        let acquired: Entry | undefined;

        for (const candidate of entries.values()) {
          if (candidate.identity !== query || !Equal.equals(values, candidate.args)) continue;

          // A failed entry, or one on a lost replica, keeps its failure for the handles that
          // hold it. A new caller gets a new entry with a new key.
          if (
            candidate.failure !== undefined ||
            Array.some([...candidate.sources.keys()], (replica) => replica.failure !== undefined)
          )
            continue;

          acquired = candidate;
          break;
        }

        if (acquired === undefined) {
          const sources = new Map<Replica, ReadonlySet<string>>();

          const { inputs } = query[QueryInternals];

          for (const state of inputs.keys())
            if (!wires.has(state.key)) return yield* Effect.die(missingState(state));

          // Bind every input before any replica opens, so a bad value opens nothing.
          const bound = yield* resolveParams(() =>
            Array.map([...inputs], ([state, collections]) => {
              const params = Record.map(state.paramCodecs, (_codec, key) => args[key]);
              bindDeclaration(state, params);

              return { state, params, collections };
            }),
          );

          for (const { state, params, collections } of bound)
            sources.set(locate(state, params), collections);

          acquired = yield* createEntry(
            host,
            query,
            args,
            `${query.name}#${++entryId}`,
            values,
            sources,
            () => closed,
          );
          entries.set(acquired.key, acquired);
        }

        const selected = acquired;
        selected.refs++;
        stop(selected.timer);
        selected.timer = undefined;
        yield* maintain;
        // A new replica is a new stream in the status.
        yield* refreshStatus;

        return selected;
      }),
    );

    // The scope's finalizer releases the entry once.
    const selected = yield* Effect.acquireRelease(acquire, (holding) =>
      lockTransition(
        Effect.gen(function* () {
          if (closed) return;
          holding.refs--;

          if (holding.refs !== 0) return;

          const lease = ++holding.lease;

          // No caller can reuse a failed entry, so it closes now, without `linger`.
          if (holding.failure !== undefined) {
            yield* perform(
              events.Close({ entry: holding, lease }),
              diagnostics === undefined ? 0 : performance.now(),
            );

            return;
          }

          holding.timer = yield* Effect.forkIn(
            Effect.andThen(waitForLinger, transition(events.Close({ entry: holding, lease }))),
            workers,
          );
        }),
      ),
    );

    // SAFETY: Entry sharing requires the same query object, so its result type matches.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The registry erases heterogeneous result types.
    return selected.handle() as EntryHandle<Rows>;
  });

  const watch: EngineService["watch"] = (query, args) =>
    Stream.unwrap(Effect.map(entry(query, args), (handle) => handle.results));

  const send = <A, E, R>(
    mutation: Mutation<A, E, R>,
    args: A,
    tx: Pending,
    done: Deferred.Deferred<void, E | MutateError>,
  ) => {
    const fail = (failure: Cause.Cause<MutateError>, recorded?: MutationOutcomeUnknown) =>
      transition(
        events.Failed({ tx, failure: recorded, settle: Deferred.failCause(done, failure) }),
      );

    const accepts = Schema.is(mutation.error);
    const transient = mutation.retry?.while ?? sendRetry?.while ?? isRetryableFault;
    const schedule = mutation.retry?.schedule ?? sendRetry?.schedule ?? defaultSendRetry;
    // A refusal is never retried, whatever `while` says.
    const retryable: Predicate.Predicate<unknown> = (error) => !accepts(error) && transient(error);
    let attempts = 0;

    // `send` may fail with anything. Only a refusal keeps its type. Each attempt has its own
    // scope, so a resource that `send` acquires lives for one attempt.
    const attempt = Effect.suspend(() => {
      attempts++;

      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- The send error is untyped by design.
      return Effect.scoped(mutation.send(args, { txid: tx.txid, attempt: attempts }));
    }).pipe(
      Effect.tapError((error) =>
        retryable(error) ? transition(events.Unknown({ tx })) : Effect.void,
      ),
      Effect.retry({ schedule, while: retryable }),
    );

    return Effect.uninterruptibleMask((restore) =>
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- Exit.match handles every send error below.
      restore(attempt).pipe(
        Effect.exit,
        Effect.flatMap(
          Exit.match({
            onSuccess: (answer) =>
              transition(events.Answer({ tx, confirmations: confirmationsOf(answer) })),
            onFailure: (cause) => {
              // A defect in `send` is a defect on the mutate caller.
              if (Cause.hasDies(cause)) return fail(Cause.die(Cause.squash(cause)));

              const error = Cause.findErrorOption(cause);

              // An interrupted send is SyncClosed when the engine closes it. Otherwise `send`
              // interrupted itself, and the write may have reached the server.
              if (Option.isNone(error)) {
                if (closed) return fail(Cause.fail(new SyncClosed()));

                const unknown = new MutationOutcomeUnknown({
                  mutation: tx.mutation,
                  txid: tx.txid,
                  attempts,
                  cause: Cause.squash(cause),
                });

                return fail(Cause.fail(unknown), unknown);
              }

              if (accepts(error.value))
                return transition(events.Failed({ tx, settle: Deferred.fail(done, error.value) }));

              const unknown = new MutationOutcomeUnknown({
                mutation: tx.mutation,
                txid: tx.txid,
                attempts,
                cause: error.value,
              });

              return fail(Cause.fail(unknown), unknown);
            },
          }),
        ),
      ),
    );
  };

  const start = Effect.fn("Sync.start")(function* <A, E, R>(
    mutation: Mutation<A, E, R>,
    args: A,
    txid = SecureRandom.uuidV4Unsafe(),
  ) {
    const done = yield* Deferred.make<void, E | MutateError>();

    const tx: Pending = {
      txid,
      mutation: mutation.name,
      optimistic: (access) => mutation.optimistic(access, args),
      started: yield* Clock.currentTimeMillis,
      epoch: 0,
      settle: Deferred.succeed(done, undefined),
      fail: (failure) => Deferred.failCause(done, failure),
      shutdown: Effect.suspend(() => Deferred.fail(done, new SyncClosed())),
      dropped: new Set(),
      state: "sending",
      sentAt: undefined,
      confirmTimeout:
        mutation.confirmTimeout === undefined
          ? confirmTimeout
          : Duration.fromInputUnsafe(mutation.confirmTimeout),
      timer: undefined,
      overdue: false,
      confirmations: undefined,
      reached: new Set(),
      writes: new Map(),
      reads: new Set(),
      touched: new Set(),
      skipped: false,
      thrown: undefined,
      reported: false,
    };

    const requestedAt = diagnostics === undefined ? 0 : performance.now();

    yield* lockTransition(
      Effect.gen(function* () {
        if (closed) {
          yield* Deferred.fail(done, new SyncClosed());

          return;
        }

        yield* perform(events.Start({ tx }), requestedAt);

        // The first run of `optimistic` threw, so nothing is sent. `tx.at` throws a bad request
        // value as a RangeError whose cause is the InvalidStreamParams. Any other throw dies.
        if (tx.thrown !== undefined && !pending.includes(tx)) {
          const thrown = tx.thrown.cause;

          yield* Deferred.done(
            done,
            yield* Effect.exit(
              resolveParams(() => {
                throw thrown;
              }),
            ),
          );

          return;
        }

        yield* Effect.forkIn(send(mutation, args, tx, done), workers);
      }),
    );

    return { txid, settled: Deferred.await(done) };
  });

  const mutate: EngineService["mutate"] = (mutation, args) =>
    Effect.flatMap(start(mutation, args), (started) => started.settled);

  const status = Effect.sync(() => current);

  // Subscribe under the transition lock, so no status falls between the first element and the
  // subscription. `refreshStatus` publishes only a status that differs from `current`, so each
  // element differs from the one before it.
  const statusChanges: Stream.Stream<Status> = Stream.unwrap(
    Effect.map(
      lockTransition(
        Effect.map(PubSub.subscribe(statuses), (subscription) => ({
          subscription,
          first: current,
        })),
      ),
      ({ subscription, first }) =>
        Stream.concat(Stream.succeed(first), Stream.fromSubscription(subscription)),
    ),
  );

  // The in-process test host can see all appends at their committed tails,
  // even if a follower has yet to enqueue a transition for them.
  const settled =
    progress === undefined
      ? lock.withPermit(Effect.void)
      : Effect.scoped(
          Effect.gen(function* () {
            const changes = yield* PubSub.subscribe(progress);

            const active = yield* lock.withPermit(
              Effect.sync(() => (closed ? [] : [...replicas.values()])),
            );

            const heads = yield* Effect.forEach(active, (replica) =>
              Effect.map(Effect.option(replica.source.head), (head) => ({ replica, head })),
            );

            const caughtUp = () =>
              Array.every(
                heads,
                ({ replica, head }) =>
                  Option.isNone(head) ||
                  replicas.get(replica.id) !== replica ||
                  replica.failure !== undefined ||
                  (replica.caughtUp &&
                    Offset.compare(replica.table.offset, head.value.offset) >= 0),
              );

            const done = lock.withPermit(
              Effect.sync(
                () => closed || (caughtUp() && Array.every([...entries.values()], answered)),
              ),
            );

            while (!(yield* done)) yield* PubSub.take(changes);
          }),
        );

  yield* Scope.addFinalizer(
    lifetime,
    Effect.gen(function* () {
      yield* lockTransition(
        Effect.sync(() => {
          closed = true;
        }),
      );
      yield* Scope.close(workers, Exit.void);

      // The results of a held entry fail. An entry with no holder ends them without an error,
      // as when its last holder closes it.
      for (const active of entries.values()) {
        active.snapshot = undefined;

        if (active.refs > 0) active.failure ??= Cause.fail(new SyncClosed());

        yield* active.publish(true);
      }

      for (const tx of pending) yield* tx.shutdown;

      entries.clear();
      replicas.clear();
      pending = [];
      yield* PubSub.shutdown(commits);
      yield* PubSub.shutdown(statuses);

      if (progress !== undefined) yield* PubSub.shutdown(progress);
    }),
  );

  return {
    service: Engine.of({
      entry,
      watch,
      mutate,
      status,
      statusChanges,
      commits: Stream.fromPubSub(commits),
    }),
    // `MemoryHost.settled` on the memory layers. Tests and the bench drive and inspect the engine
    // through these. They stay off the service.
    settled,
    start,
    latest: () => latest,
    inspect: (id: string) => replicas.get(id),
    segments: (txid: string) =>
      Option.getOrUndefined(Array.findFirst(pending, (tx) => tx.txid === txid))?.dropped,
  };
});

export const layer = <G extends Streamsy.Group>(
  options: Options<G>,
): Layer.Layer<Engine, never, Streamsy.Services<G>> =>
  Layer.effect(
    Engine,
    Effect.map(makeEngine(options), (made) => made.service),
  );

export const layerForMemory = <G extends Streamsy.Group>(
  options: Options<G>,
): Layer.Layer<Engine | MemoryHost, never, Streamsy.Services<G>> =>
  Layer.effectContext(
    Effect.map(makeEngine(options, undefined, true), (made) =>
      Context.make(Engine, made.service).pipe(
        Context.add(MemoryHost, MemoryHost.of({ settled: made.settled })),
      ),
    ),
  );
