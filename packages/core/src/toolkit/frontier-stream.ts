/**
 * Frontier streams: one Durable State stream that indexes the writes of a family of
 * source streams.
 *
 * A frontier stream declaration is a State stream with one `stream` collection. Each row
 * is the latest known state of one source stream. A projection writes the rows:
 * `Projection.frontier` in `@streamsy/projection` reads one source stream and
 * appends its row with a producer tuple, on the same owner or another one. A
 * frontier stream on another owner must exist first: its owner creates it at start.
 * The typed service is the normal State service.
 */
import { Array, Data, Effect, Option, Record, Schema, Stream, type Context } from "effect";
import { compare } from "../offset/index.ts";
import { type Offset, StreamId } from "../schema/index.ts";
import type { StartOffset } from "../protocol/options.ts";
import type { InvalidStreamParams } from "../fault.ts";
import { Frontier, frontier } from "./frontier.ts";
import * as Route from "./route.ts";
import * as StreamAddress from "./address.ts";
import type * as Streams from "./streams.ts";
import { state, type Api } from "./streamsy.ts";

/**
 * The one collection of every frontier stream. Its State `type` is `stream`, and each row is a
 * `Frontier`: the source stream id, a position in the source that the row's writer vouches
 * for, and `closed` when the source is closed. The stream holding the row says what is
 * vouched: written in a source frontier stream, or accepted in a projection's frontier stream.
 */
export const frontierStreamCollections = { stream: frontier } as const;

export type FrontierStreamCollections = typeof frontierStreamCollections;

/** One item of a frontier stream. */
export type FrontierEvent = StreamAddress.CollectionsEvent<FrontierStreamCollections>;

/**
 * The codec of one frontier stream message: a `stream` change or a State control.
 * A client that decodes raw JSON pages uses it in place of a typed service.
 */
export const FrontierMessage: Schema.Codec<
  FrontierEvent,
  StreamAddress.CollectionsEncodedEvent<FrontierStreamCollections>
> = Schema.Union([
  StreamAddress.stateChange({ type: "stream", schema: Frontier }),
  StreamAddress.stateControl,
]);

/**
 * Declare a frontier stream: a State stream of `Frontier` rows at a template.
 *
 * ```ts
 * class UserFrontier extends Streamsy.frontierStream<UserFrontier>()("App/UserFrontier", "users/:user/frontier", {
 *   params: { user: UserKey },
 * }) {}
 * ```
 *
 * The declaration names no sources. A `Projection.frontier` binding links one
 * source stream to one frontier stream, with params of its own.
 */
export const frontierStream =
  <Self>() =>
  <const Name extends string, const Template extends string, C extends Route.ParamCodecs>(
    name: Name,
    template: Template,
    options: { readonly params: C & Route.ExactTemplateParams<Template, C> },
  ) =>
    state<Self>()<Name, Template, C, FrontierStreamCollections>(name, template, {
      params: options.params,
      collections: frontierStreamCollections,
    });

/** One action for a consumer of a frontier stream. */
export type FrontierItem = Data.TaggedEnum<{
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

/** Constructors and matchers for `FrontierItem`. */
export const FrontierItem = Data.taggedEnum<FrontierItem>();

/** One batch of frontier actions. Save `offset` as the frontier cursor after every item is handled. */
export interface FrontierBatch {
  readonly items: ReadonlyArray<FrontierItem>;
  readonly offset: Offset;
  readonly upToDate: boolean;
}

export interface FollowFrontierOptions extends Omit<Streams.FollowOptions, "offset"> {
  /** The saved frontier stream cursor. Default: `-1`, a cold start. */
  readonly from?: StartOffset;
  /** Saved source cursors. Read again for each batch, so the consumer may update the map. */
  readonly cursors: ReadonlyMap<StreamId, string>;
}

/** Follow options for a wait, including a saved frontier stream cursor. */
export type AwaitFrontierOptions = Omit<FollowFrontierOptions, "cursors">;

export interface FrontierActionsOptions {
  /** Saved source cursors. A missing entry starts from `-1`. */
  readonly cursors: ReadonlyMap<StreamId, string>;
  /** The streams of a snapshot that an earlier batch left open. */
  readonly snapshot?: ReadonlySet<StreamId> | undefined;
}

/** The actions of one frontier batch, and the snapshot state for the next batch. */
export interface FrontierActions {
  readonly items: ReadonlyArray<FrontierItem>;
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
 * The actions for one batch of frontier stream messages. The function is pure: it reads
 * no stream and changes none of its inputs. Rows for one stream collapse to one
 * item; a delete then an upsert of one stream gives `Removed`, then `Dirty` from
 * `-1`. Pass the returned `snapshot` to the call for the next batch.
 *
 * `followFrontier` uses it over a typed service. A client with its own HTTP reader
 * decodes each page with `FrontierMessage` and calls it directly.
 */
export function frontierActions(
  events: ReadonlyArray<FrontierEvent>,
  options: FrontierActionsOptions,
): FrontierActions {
  const { cursors } = options;
  const items: Array<FrontierItem> = [];
  let pending = new Map<StreamId, Pending>();
  let reset = false;
  let open = options.snapshot === undefined ? undefined : new Set(options.snapshot);

  const flush = () => {
    for (const [stream, entry] of pending) {
      if (entry.removed) items.push(FrontierItem.Removed({ stream }));

      if (Option.isSome(entry.dirty))
        items.push(FrontierItem.Dirty({ stream, ...entry.dirty.value }));
    }

    pending = new Map();
  };

  for (const event of events) {
    if (StreamAddress.isControl(event)) {
      const control = event.headers.control;

      if (control === "reset") {
        pending = new Map();
        items.length = 0;
        items.push(FrontierItem.Reset());
        reset = true;
        open = undefined;
      } else if (control === "snapshot-start") open = new Set();
      else if (open !== undefined) {
        flush();
        items.push(FrontierItem.Snapshot({ streams: open }));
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
 * Follow one frontier stream and give the actions for each batch: which source
 * streams to read, from which cursor, and which to drop. The helper reads no
 * source stream. Save each source cursor first and the frontier cursor (`offset`)
 * last; a stop between the two reads the same rows again, and the offset check
 * skips the streams that were already read.
 */
export function followFrontier<Self, P>(
  declaration: Context.Key<Self, Api<P, FrontierEvent>>,
  params: P,
  options: FollowFrontierOptions,
): Stream.Stream<FrontierBatch, Streams.FollowFailure | InvalidStreamParams, Self> {
  const { from, cursors, ...follow } = options;

  return Stream.unwrap(
    Effect.map(Effect.service(declaration), (service) =>
      service.follow(params, { ...follow, offset: from }).pipe(
        Stream.mapAccum(
          (): ReadonlySet<StreamId> | undefined => undefined,
          (snapshot, batch) => {
            const next = frontierActions(batch.items, { cursors, snapshot });

            const out: FrontierBatch = {
              items: next.items,
              offset: batch.offset,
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
    throw new RangeError(
      "awaitFrontier requires a State class with one Streamsy.frontier collection",
    );

  return name;
};

/**
 * Wait until the frontier row for `stream` reaches `offset`. `declaration` is a
 * frontier stream or any State class with one `Streamsy.frontier` collection; the
 * other collections are read and skipped. Works with local and remote
 * services. Callers choose their own timeout. Removed source ids must not be
 * reused; a new generation needs a new stream or a State reset. Without
 * `options.from`, each call reads the history from the start.
 */
export const awaitFrontier = <Self, P, C extends StreamAddress.Collections>(
  declaration: FrontierSource<Self, P, C>,
  params: P,
  target: { readonly stream: string; readonly offset: string },
  options: AwaitFrontierOptions = {},
): Effect.Effect<void, Streams.FollowFailure | InvalidStreamParams, Self> => {
  const type = frontierCollection(declaration.collections);
  const stream = StreamId.make(target.stream);
  const { from, ...follow } = options;

  return Stream.unwrap(
    Effect.map(Effect.service(declaration), (service) =>
      service.follow(params, { ...follow, offset: from }).pipe(
        Stream.mapAccum(
          (): ReadonlySet<StreamId> | undefined => undefined,
          (snapshot, batch) => {
            // Controls apply to the whole State stream; other collections are skipped.
            const events = Array.filter(
              batch.items,
              (event): event is FrontierEvent =>
                StreamAddress.isControl(event) || event.type === type,
            );

            const next = frontierActions(events, { cursors: new Map(), snapshot });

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
            FrontierItem.$is("Reset")(item) ||
            (FrontierItem.$is("Removed")(item) && item.stream === stream) ||
            (FrontierItem.$is("Snapshot")(item) && !item.streams.has(stream))
          )
            current = Option.none();
          else if (FrontierItem.$is("Dirty")(item) && item.stream === stream)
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
