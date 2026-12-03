import type {
  LocalHost,
  LocalInputChange,
  LocalOutputChange,
  ViewDataFault,
  ViewClosed,
} from "@streamsy/views";
import {
  Array,
  Effect,
  Option,
  Predicate,
  Record,
  Schema,
  Stream,
  SubscriptionRef,
  type Fiber,
} from "effect";
import { Failure } from "./failure.ts";
import type { Pending } from "./overlay.ts";
import { type Query, type QueryCircuit, QueryInternals, type Result } from "./query.ts";
import type { Replica } from "./replica.ts";
import type { SeedRow } from "./table.ts";

export interface EntryHandle<A> {
  readonly key: string;
  readonly results: Stream.Stream<Result<A>, Failure>;
  readonly current: Effect.Effect<Option.Option<Result<A>>>;
  readonly release: Effect.Effect<void>;
}

type EntryState = Result<unknown> | Failure | undefined | null;

/**
 * A failed circuit call fails only its own query. `cause` is the `ViewClosed` or `ViewDataFault`,
 * or a defect: Views keeps defects as defects, and one query's defect must not stop the engine.
 */
const circuitFailure = (key: string, cause: unknown) =>
  new Failure({ reason: `Query ${key} failed in its local circuit`, cause });

/** One ref-counted local circuit and its committed result. */
export class Entry {
  refs = 0;
  timer: Fiber.Fiber<void> | undefined;
  lease = 0;
  opening = false;
  circuit: QueryCircuit<unknown> | undefined;
  failure: Failure | undefined;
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
  ) {}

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

    const fail = (cause: unknown) =>
      Effect.sync(() => {
        this.failure = circuitFailure(this.key, cause);

        return { rows: seed.length, outputs: 0 };
      });

    return this.openCircuit(seed).pipe(
      Effect.map((circuit) => {
        this.circuit = circuit;

        return { rows: seed.length, outputs: circuit.seeded.length };
      }),
      Effect.catchTags({ ViewClosed: fail, ViewDataFault: fail }),
      Effect.catchDefect(fail),
    );
  }

  close() {
    const circuit = this.circuit;
    this.circuit = undefined;

    if (circuit === undefined) return Effect.void;

    const fail = (cause: unknown) =>
      Effect.sync(() => {
        this.failure ??= circuitFailure(this.key, cause);
      });

    return circuit.close.pipe(
      Effect.catchTags({ ViewClosed: fail, ViewDataFault: fail }),
      Effect.catchDefect(fail),
    );
  }

  apply(changes: ReadonlyArray<LocalInputChange>) {
    const circuit = this.circuit;

    if (circuit === undefined) return Effect.succeed([]);

    const fail = (cause: unknown) =>
      Effect.sync(() => {
        this.failure = circuitFailure(this.key, cause);
      }).pipe(Effect.andThen(Effect.suspend(() => this.close())), Effect.as([]));

    return circuit
      .apply(changes)
      .pipe(Effect.catchTags({ ViewClosed: fail, ViewDataFault: fail }), Effect.catchDefect(fail));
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

  publish(closed = false) {
    return SubscriptionRef.set(this.updates, this.failure ?? (closed ? null : this.snapshot));
  }

  handle(release: Effect.Effect<void>): EntryHandle<unknown> {
    return {
      key: this.key,
      results: SubscriptionRef.changes(this.updates).pipe(
        Stream.takeWhile((value) => value !== null),
        Stream.filter(Predicate.isNotUndefined),
        Stream.mapEffect((value) =>
          Schema.is(Failure)(value) ? Effect.fail(value) : Effect.succeed(value),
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
) {
  const updates = yield* SubscriptionRef.make<EntryState>(undefined);

  const open = query[QueryInternals].open;

  return new Entry(key, query, values, sources, (seed) => open(host, args, seed), updates);
});
