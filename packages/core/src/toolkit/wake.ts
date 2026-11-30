/**
 * Wake streams: one Durable State stream that indexes the writes of a family of
 * source streams.
 *
 * A wake declaration is a State stream with one `stream` collection. Each row
 * is the latest known state of one source stream. A projection writes the rows:
 * `Projection.wake` in `@streamsy/projection` reads one source stream and
 * appends its row with a producer tuple, on the same owner or another one. A
 * wake stream on another owner must exist first: its owner creates it at start.
 * The typed service is the normal State service.
 */
import { Array, Data, Effect, Option, Record, Schema, Stream, type Context } from "effect";
import { compare } from "../offset/index.ts";
import { StreamId } from "../schema/index.ts";
import { Frontier, frontier } from "./frontier.ts";
import * as Route from "./route.ts";
import * as StreamAddress from "./address.ts";
import type * as Streams from "./streams.ts";
import { state, type Api } from "./streamsy.ts";

/**
 * The one collection of every wake stream. Its State `type` is `stream`, and each row is a
 * `Frontier`: the source stream id, a position in the source that the row's writer vouches
 * for, and `closed` when the source is closed. The stream holding the row says what is
 * vouched: written in a source wake stream, or accepted in a projection's frontier stream.
 */
export const wakeCollections = { stream: frontier } as const;

export type WakeCollections = typeof wakeCollections;

/** One item of a wake stream. */
export type WakeEvent = StreamAddress.CollectionsEvent<WakeCollections>;

/**
 * The codec of one wake stream message: a `stream` change or a State control.
 * A client that decodes raw JSON pages uses it in place of a typed service.
 */
export const WakeMessage: Schema.Codec<
  WakeEvent,
  StreamAddress.CollectionsEncodedEvent<WakeCollections>
> = Schema.Union([
  StreamAddress.stateChange({ type: "stream", schema: Frontier }),
  StreamAddress.stateControl,
]);

/**
 * Declare a wake stream: a State stream of `Frontier` rows at a template.
 *
 * ```ts
 * class UserWake extends Streamsy.wake<UserWake>()("App/UserWake", "users/:user/wake", {
 *   params: { user: UserKey },
 * }) {}
 * ```
 *
 * The declaration names no sources. A `Projection.wake` binding links one
 * source stream to one wake stream, with params of its own.
 */
export const wake =
  <Self>() =>
  <const Name extends string, const Template extends string, C extends Route.ParamCodecs>(
    name: Name,
    template: Template,
    options: { readonly params: C & Route.ExactTemplateParams<Template, C> },
  ) =>
    state<Self>()<Name, Template, C, WakeCollections>(name, template, {
      params: options.params,
      collections: wakeCollections,
    });

/** One action for a consumer of a wake stream. */
export type WakeItem = Data.TaggedEnum<{
  /** Read `stream` from `from` up to at least `offset`, then save its cursor. */
  Dirty: {
    readonly stream: StreamId;
    readonly from: string;
    readonly offset: string;
    readonly closed: boolean;
  };
  /** The stream was removed. Drop its cursor and its local data. */
  Removed: { readonly stream: StreamId };
  /** Drop every cursor. The items after this one start each stream from `-1`. */
  Reset: {};
  /** A complete snapshot ended. Drop each stream that `streams` does not hold. */
  Snapshot: { readonly streams: ReadonlySet<StreamId> };
}>;

/** Constructors and matchers for `WakeItem`. */
export const WakeItem = Data.taggedEnum<WakeItem>();

/** One batch of wake actions. Save `offset` as the wake cursor after every item is handled. */
export interface WakeBatch {
  readonly items: ReadonlyArray<WakeItem>;
  readonly offset: string;
  readonly upToDate: boolean;
}

export interface FollowWakeOptions extends Omit<Streams.FollowOptions, "offset"> {
  /** The saved wake cursor. Default: `-1`, a cold start. */
  readonly from?: string;
  /** Saved source cursors. Read again for each batch, so the consumer may update the map. */
  readonly cursors: ReadonlyMap<StreamId, string>;
}

/** Follow options for a wait, including a saved wake cursor. */
export type AwaitWakeOptions = Omit<FollowWakeOptions, "cursors">;

export interface WakeActionsOptions {
  /** Saved source cursors. A missing entry starts from `-1`. */
  readonly cursors: ReadonlyMap<StreamId, string>;
  /** The streams of a snapshot that an earlier batch left open. */
  readonly snapshot?: ReadonlySet<StreamId> | undefined;
}

/** The actions of one wake batch, and the snapshot state for the next batch. */
export interface WakeActions {
  readonly items: ReadonlyArray<WakeItem>;
  /** The streams of a snapshot that is still open. Pass it to the next call. */
  readonly snapshot: ReadonlySet<StreamId> | undefined;
}

interface Pending {
  removed: boolean;
  dirty: Option.Option<{
    readonly from: string;
    readonly offset: string;
    readonly closed: boolean;
  }>;
}

/**
 * The actions for one batch of wake messages. The function is pure: it reads
 * no stream and changes none of its inputs. Rows for one stream collapse to one
 * item; a delete then an upsert of one stream gives `Removed`, then `Dirty` from
 * `-1`. Pass the returned `snapshot` to the call for the next batch.
 *
 * `followWake` uses it over a typed service. A client with its own HTTP reader
 * decodes each page with `WakeMessage` and calls it directly.
 */
export function wakeActions(
  events: ReadonlyArray<WakeEvent>,
  options: WakeActionsOptions,
): WakeActions {
  const { cursors } = options;
  const items: Array<WakeItem> = [];
  let pending = new Map<StreamId, Pending>();
  let reset = false;
  let open = options.snapshot === undefined ? undefined : new Set(options.snapshot);

  const flush = () => {
    for (const [stream, entry] of pending) {
      if (entry.removed) items.push(WakeItem.Removed({ stream }));

      if (Option.isSome(entry.dirty)) items.push(WakeItem.Dirty({ stream, ...entry.dirty.value }));
    }

    pending = new Map();
  };

  for (const event of events) {
    if (StreamAddress.isControl(event)) {
      const control = event.headers.control;

      if (control === "reset") {
        pending = new Map();
        items.length = 0;
        items.push(WakeItem.Reset());
        reset = true;
        open = undefined;
      } else if (control === "snapshot-start") open = new Set();
      else if (open !== undefined) {
        flush();
        items.push(WakeItem.Snapshot({ streams: open }));
        open = undefined;
      }

      continue;
    }

    const stream = StreamId.make(event.key);
    const prior = pending.get(stream);
    // Re-inserting moves the stream to the end, so items keep write order.
    pending.delete(stream);

    if (!StreamAddress.isUpsert(event)) {
      pending.set(stream, { removed: true, dirty: Option.none() });
      open?.delete(stream);
      continue;
    }

    const row: Frontier = event.value;
    const removed = prior?.removed ?? false;
    const base = removed || reset ? "-1" : (cursors.get(stream) ?? "-1");
    const dirty = compare(row.offset, base) > 0 || row.closed === true;

    pending.set(stream, {
      removed,
      dirty: dirty
        ? Option.some({ from: base, offset: row.offset, closed: row.closed === true })
        : Option.none(),
    });
    open?.add(stream);
  }

  flush();

  return { items, snapshot: open };
}

/**
 * Follow one wake stream and give the actions for each batch: which source
 * streams to read, from which cursor, and which to drop. The helper reads no
 * source stream. Save each source cursor first and the wake cursor (`offset`)
 * last; a stop between the two reads the same rows again, and the offset check
 * skips the streams that were already read.
 */
export function followWake<Self, P>(
  declaration: Context.Key<Self, Api<P, WakeEvent>>,
  params: P,
  options: FollowWakeOptions,
): Stream.Stream<WakeBatch, Streams.FollowFailure, Self> {
  const { from, cursors, ...follow } = options;

  return Stream.unwrap(
    Effect.map(Effect.service(declaration), (service) =>
      service.follow(params, { ...follow, offset: from }).pipe(
        Stream.mapAccum(
          (): ReadonlySet<StreamId> | undefined => undefined,
          (snapshot, batch) => {
            const next = wakeActions(batch.items, { cursors, snapshot });

            const out: WakeBatch = {
              items: next.items,
              offset: batch.nextOffset,
              upToDate: batch.upToDate,
            };

            return [next.snapshot, [out]] as const;
          },
        ),
      ),
    ),
  );
}

/** A State class: a service key that also lists its collections. */
export type FrontierSource<Self, P, C extends StreamAddress.Collections> = Context.Key<
  Self,
  Api<P, StreamAddress.CollectionsEvent<C>>
> & { readonly collections: C };

/** The name of the collection declared with `Streamsy.frontier`, found by schema identity. */
const frontierCollection = (collections: StreamAddress.Collections): string => {
  const names = Array.filter(
    Record.keys(collections),
    (name) => collections[name]?.schema === Frontier && collections[name]?.key === "stream",
  );

  const [name] = names;

  if (name === undefined || names.length > 1)
    throw new RangeError("awaitWake requires a State class with one Streamsy.frontier collection");

  return name;
};

/**
 * Wait until the frontier row for `stream` reaches `offset`. `declaration` is a
 * wake stream or any State class with one `Streamsy.frontier` collection; the
 * other collections are read and skipped. Works with local and remote
 * services. Callers choose their own timeout. Removed source ids must not be
 * reused; a new generation needs a new stream or a State reset. Without
 * `options.from`, each call reads the history from the start.
 */
export const awaitWake = <Self, P, C extends StreamAddress.Collections>(
  declaration: FrontierSource<Self, P, C>,
  params: P,
  target: { readonly stream: string; readonly offset: string },
  options: AwaitWakeOptions = {},
): Effect.Effect<void, Streams.FollowFailure, Self> => {
  const type = frontierCollection(declaration.collections);
  const stream = StreamId.make(target.stream);
  const { from, ...follow } = options;

  return Stream.unwrap(
    Effect.map(Effect.service(declaration), (service) =>
      service.follow(params, { ...follow, offset: from }).pipe(
        Stream.mapAccum(
          (): ReadonlySet<StreamId> | undefined => undefined,
          (snapshot, batch) => {
            // Controls apply to the whole State stream; only frontier rows are wake rows.
            const events = Array.filter(
              batch.items,
              (event): event is WakeEvent => StreamAddress.isControl(event) || event.type === type,
            );

            const next = wakeActions(events, { cursors: new Map(), snapshot });

            return [next.snapshot, [{ items: next.items, upToDate: batch.upToDate }]] as const;
          },
        ),
      ),
    ),
  ).pipe(
    Stream.mapAccum(
      () => Option.none<string>(),
      (observed, batch) => {
        let current = observed;

        for (const item of batch.items) {
          if (
            WakeItem.$is("Reset")(item) ||
            (WakeItem.$is("Removed")(item) && item.stream === stream) ||
            (WakeItem.$is("Snapshot")(item) && !item.streams.has(stream))
          )
            current = Option.none();
          else if (WakeItem.$is("Dirty")(item) && item.stream === stream)
            current = Option.some(item.offset);
        }

        // Catch up before answering so a reset or removal on a later page wins
        // over rows from an earlier generation in the replayed history.
        return [
          current,
          [batch.upToDate && Option.isSome(current) && compare(current.value, target.offset) >= 0],
        ] as const;
      },
    ),
    Stream.filter((reached) => reached),
    Stream.runHead,
    Effect.flatMap((found) => (Option.isSome(found) ? Effect.void : Effect.never)),
  );
};
