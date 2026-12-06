import type {
  LocalHost,
  LocalInputChange,
  LocalOutputChange,
  ViewDataFault,
  ViewClosed,
} from "@streamsy/views";
import {
  Array,
  Cause,
  Effect,
  Option,
  Predicate,
  Record,
  Stream,
  SubscriptionRef,
  type Fiber,
} from "effect";
import { type ResultError, SyncClosed } from "./errors.ts";
import type { Pending } from "./overlay.ts";
import { type Query, type QueryCircuit, QueryInternals, type Result } from "./query.ts";
import type { Replica } from "./replica.ts";
import type { SeedRow } from "./table.ts";

export interface EntryHandle<A> {
  readonly key: string;
  readonly results: Stream.Stream<Result<A>, ResultError>;
  readonly current: Effect.Effect<Option.Option<Result<A>>>;
  readonly release: Effect.Effect<void>;
}

/** A result, the failure of the entry's results, nothing yet, or `null` once the entry closed. */
type EntryState =
  | Result<unknown>
  | { readonly failure: Cause.Cause<ResultError> }
  | undefined
  | null;

/** One ref-counted local circuit and its committed result. */
export class Entry {
  refs = 0;
  timer: Fiber.Fiber<void> | undefined;
  lease = 0;
  opening = false;
  circuit: QueryCircuit<unknown> | undefined;
  /** Set once the entry's results fail. Its handles keep it, and no new caller gets the entry. */
  failure: Cause.Cause<ResultError> | undefined;
  snapshot: Result<unknown> | undefined;

  constructor(
    readonly key: string,
    readonly identity: Pick<Query<never, unknown>, "name">,
    readonly args: Readonly<Record<string, unknown>>,
    readonly sources: ReadonlyMap<Replica, ReadonlySet<string>>,
    readonly openCircuit: (
      seed: Iterable<SeedRow>,
    ) => Effect.Effect<QueryCircuit<unknown>, ViewClosed | ViewDataFault>,
    private readonly updates: SubscriptionRef.SubscriptionRef<EntryState>,
    /** True while the engine closes. */
    private readonly closing: () => boolean = () => false,
  ) {}

  /**
   * A failed circuit call fails only its own query. A `ViewDataFault` passes through. Only the
   * engine closes its circuits, so `ViewClosed` is `SyncClosed` while the engine closes and a
   * defect otherwise. A defect stays a defect: Views keeps defects as defects, and one query's
   * defect must not stop the engine.
   */
  private circuitFailure(cause: Cause.Cause<ViewClosed | ViewDataFault>): Cause.Cause<ResultError> {
    const error = Cause.findErrorOption(cause);

    if (Cause.hasDies(cause) || Option.isNone(error)) return Cause.die(Cause.squash(cause));

    if (Predicate.isTagged(error.value, "ViewDataFault")) return Cause.fail(error.value);

    return this.closing() ? Cause.fail(new SyncClosed()) : Cause.die(error.value);
  }

  get ready() {
    for (const replica of this.sources.keys()) if (!replica.caughtUp) return false;

    return true;
  }

  open() {
    const seed: SeedRow[] = [];

    for (const [replica, collections] of this.sources)
      for (const { type, key, row } of replica.visible.values())
        if (collections.has(type))
          seed.push({
            state: replica.source.state.key,
            collection: type,
            kind: "upsert",
            key,
            value: row,
          });

    return this.openCircuit(seed).pipe(
      Effect.map((circuit) => {
        this.circuit = circuit;

        return { rows: seed.length, outputs: circuit.seeded.length };
      }),
      Effect.catchCause((cause) =>
        Effect.sync(() => {
          this.failure = this.circuitFailure(cause);

          return { rows: seed.length, outputs: 0 };
        }),
      ),
    );
  }

  close() {
    const circuit = this.circuit;
    this.circuit = undefined;

    if (circuit === undefined) return Effect.void;

    return circuit.close.pipe(
      Effect.catchCause((cause) =>
        Effect.sync(() => {
          this.failure ??= this.circuitFailure(cause);
        }),
      ),
    );
  }

  apply(changes: ReadonlyArray<LocalInputChange>) {
    const circuit = this.circuit;

    if (circuit === undefined) return Effect.succeed([]);

    return circuit.apply(changes).pipe(
      Effect.catchCause((cause) =>
        Effect.sync(() => {
          this.failure = this.circuitFailure(cause);
        }).pipe(
          Effect.andThen(Effect.suspend(() => this.close())),
          Effect.as<ReadonlyArray<LocalOutputChange>>([]),
        ),
      ),
    );
  }

  refresh(pending: ReadonlyArray<Pending>, delta: ReadonlyArray<LocalOutputChange> | undefined) {
    if (this.circuit === undefined || this.failure !== undefined) return false;

    const previous = this.snapshot;

    const hasPending = Array.some(pending, (tx) => {
      for (const [replica, collections] of this.sources)
        for (const write of tx.writes.get(replica.id)?.values() ?? [])
          if (collections.has(write.type)) return true;

      return false;
    });

    if (previous !== undefined && delta === undefined && previous.pending === hasPending) {
      let changed = false;

      for (const replica of this.sources.keys())
        if (previous.offsets[replica.id] !== replica.table.offset) changed = true;

      if (!changed) return false;
    }

    this.snapshot = {
      // Published rows never change, so a refresh without a row change can share them.
      rows: previous !== undefined && delta === undefined ? previous.rows : this.circuit.rows(),
      pending: hasPending,
      offsets: Object.freeze(
        Record.fromEntries(
          Array.map([...this.sources.keys()], (r) => [r.id, r.table.offset] as const),
        ),
      ),
    };

    return true;
  }

  /** `closed` ends the results without an error, unless the entry has a failure. */
  publish(closed = false) {
    const failure = this.failure;

    return SubscriptionRef.set(
      this.updates,
      failure === undefined ? (closed ? null : this.snapshot) : { failure },
    );
  }

  handle(release: Effect.Effect<void>): EntryHandle<unknown> {
    return {
      key: this.key,
      results: SubscriptionRef.changes(this.updates).pipe(
        Stream.takeWhile((value) => value !== null),
        Stream.filter(Predicate.isNotUndefined),
        Stream.mapEffect((value) =>
          "failure" in value ? Effect.failCause(value.failure) : Effect.succeed(value),
        ),
      ),
      current: Effect.sync(() => Option.fromUndefinedOr(this.snapshot)),
      release,
    };
  }
}

export const createEntry = Effect.fn("Sync.createEntry")(function* <A, B>(
  host: LocalHost,
  query: Query<A, B>,
  args: A,
  key: string,
  values: Readonly<Record<string, unknown>>,
  sources: ReadonlyMap<Replica, ReadonlySet<string>>,
  closing: () => boolean,
) {
  const updates = yield* SubscriptionRef.make<EntryState>(undefined);

  const open = query[QueryInternals].open;

  return new Entry(key, query, values, sources, (seed) => open(host, args, seed), updates, closing);
});
