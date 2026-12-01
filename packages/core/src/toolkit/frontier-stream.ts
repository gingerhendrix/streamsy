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
import { Array, Data, Effect, Option, Predicate, Record, Schema, Stream } from "effect";
import { compare, isValid } from "../offset/index.ts";
import { type Offset, StreamId } from "../schema/index.ts";
import type { StartOffset } from "../protocol/options.ts";
import { Frontier, frontier } from "./frontier.ts";
import * as Route from "./route.ts";
import type * as StreamAddress from "./address.ts";
import * as DurableState from "./durable-state.ts";
import type * as Streams from "./streams.ts";
import { state, type StreamHandle } from "./streamsy.ts";

/**
 * The one collection of every frontier stream. Its State `type` is `stream`, and each row is a
 * `Frontier`: the source stream id, a position in the source that the row's writer vouches
 * for, and `closed` when the source is closed. The stream holding the row says what is
 * vouched: written in a source frontier stream, or accepted in a projection's frontier stream.
 */
export const frontierStreamCollections = { stream: frontier } as const;

export type FrontierStreamCollections = typeof frontierStreamCollections;

/** One item of a frontier stream. */
export type FrontierEvent = DurableState.CollectionsEvent<FrontierStreamCollections>;

/**
 * The codec of one frontier stream message: a `stream` change or a State control.
 * A client that decodes raw JSON pages uses it in place of a typed service.
 */
export const FrontierMessage: Schema.Codec<
  FrontierEvent,
  DurableState.CollectionsEncodedEvent<FrontierStreamCollections>
> = Schema.Union([
  DurableState.changeCodec({ type: "stream", schema: Frontier }),
  DurableState.controlCodec,
]);

/** The options of `frontierStream`. A singleton template needs no options, so the argument is optional. */
export type FrontierStreamOptions<Template extends string, C extends Route.ParamCodecs> =
  Route.IsSingleton<Template> extends true
    ? [options?: Route.ParamsOption<Template, C>]
    : [options: Route.ParamsOption<Template, C>];

/**
 * Declare a frontier stream: a State stream of `Frontier` rows at a template.
 *
 * ```ts
 * class UserFrontier extends Streamsy.frontierStream<UserFrontier>()("App/UserFrontier", "users/:user/frontier", {
 *   params: { user: UserKey },
 * }) {}
 * ```
 *
 * A template without `:name` declares a singleton frontier stream and may omit `params`,
 * and so the whole options argument: `Streamsy.frontierStream<Wake>()("App/Wake", "wake")`.
 * The declaration names no sources. A `Projection.frontier` binding links one
 * source stream to one frontier stream, with params of its own.
 */
export const frontierStream =
  <Self>() =>
  <const Name extends string, const Template extends string, C extends Route.ParamCodecs = {}>(
    name: Name,
    template: Template & Route.LiteralTemplate<Template>,
    ...[options]: FrontierStreamOptions<Template, C>
  ) =>
    state<Self>()<Name, Template, C, FrontierStreamCollections>(name, template, {
      // SAFETY: the argument tuple allows an omitted options argument only for a singleton
      // template, where `params` is optional and `state` reads a missing record as `{}`.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The invariant is stated in the comment above.
      ...(options as Route.ParamsOption<Template, C>),
      collections: frontierStreamCollections,
    });

/** One action for a consumer of a frontier stream. */
export type FrontierItem = Data.TaggedEnum<{
  /** Read `stream` from `from` up to at least `offset`, then save its cursor. */
  Dirty: {
    readonly stream: StreamId;
    /** The saved cursor of `stream`, or `-1`. Pass it as the `offset` of a read. */
    readonly from: StartOffset;
    /** The position the frontier row reports for `stream`. */
    readonly offset: Offset;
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
  readonly cursors: ReadonlyMap<StreamId, Offset>;
}

/** Follow options for a wait, including a saved frontier stream cursor. */
export type AwaitFrontierOptions = Omit<FollowFrontierOptions, "cursors">;

export interface FrontierActionsOptions {
  /** Saved source cursors. A missing entry starts from `-1`. */
  readonly cursors: ReadonlyMap<StreamId, Offset>;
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
    readonly from: StartOffset;
    readonly offset: Offset;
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
    if (DurableState.isControl(event)) {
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

    if (!DurableState.isUpsert(event)) {
      pending.set(stream, { removed: true, dirty: Option.none() });
      open?.delete(stream);
      continue;
    }

    const row: Frontier = event.value;
    const removed = prior?.removed ?? false;
    const base: StartOffset = removed || reset ? "-1" : (cursors.get(stream) ?? "-1");
    // A row whose offset is not an `Offset`, such as `-1` or an empty string, reports no progress.
    const offset = isValid(row.offset) ? row.offset : undefined;
    const dirty = offset !== undefined && (compare(offset, base) > 0 || row.closed === true);

    pending.set(stream, {
      removed,
      dirty: dirty
        ? Option.some({ from: base, offset, closed: row.closed === true })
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
export function followFrontier<E, RD, RE>(
  stream: StreamHandle<FrontierEvent, E, RD, RE>,
  options: FollowFrontierOptions,
): Stream.Stream<FrontierBatch, Streams.FollowFailure | E, RD> {
  const { from, cursors, ...follow } = options;

  return stream.follow({ ...follow, offset: from }).pipe(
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
  );
}

/**
 * The collections of a State address. The handle types its address as a plain stream address,
 * so the collections are read from the value. A stream that is not State has none.
 */
const collectionsOf = (
  address: StreamAddress.StreamAddress<unknown, unknown, unknown>,
): DurableState.Collections => {
  if (!Predicate.hasProperty(address, "collections") || !Predicate.isObject(address.collections))
    return {};

  // SAFETY: a State route builds every address with its declared collections record.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: `collections` on a stream address is always the State route's record.
  return address.collections as DurableState.Collections;
};

/** The name of the collection declared with `Streamsy.frontier`, found by schema identity. */
const frontierCollection = (collections: DurableState.Collections): string => {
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
 * Wait until the frontier row for `stream` reaches `offset`. `stream` is the handle of a
 * frontier stream or of any State stream with one `Streamsy.frontier` collection; the
 * other collections are read and skipped. Another stream dies with a `RangeError`. Works
 * with local and remote services. Callers choose their own timeout. Removed source ids
 * must not be reused; a new generation needs a new stream or a State reset. Without
 * `options.from`, each call reads the history from the start.
 */
export const awaitFrontier = <C extends DurableState.Collections, E, RD, RE>(
  stream: StreamHandle<DurableState.CollectionsEvent<C>, E, RD, RE>,
  target: { readonly stream: string; readonly offset: string },
  options: AwaitFrontierOptions = {},
): Effect.Effect<void, Streams.FollowFailure | E, RD> => {
  const source = StreamId.make(target.stream);
  const { from, ...follow } = options;

  return Stream.unwrap(
    Effect.map(stream.address, (address) => {
      // A stream without one frontier collection is a caller bug: the throw is a defect.
      const type = frontierCollection(collectionsOf(address));

      return stream.follow({ ...follow, offset: from }).pipe(
        Stream.mapAccum(
          (): ReadonlySet<StreamId> | undefined => undefined,
          (snapshot, batch) => {
            // Controls apply to the whole State stream; other collections are skipped.
            const events = Array.filter(
              batch.items,
              (event): event is FrontierEvent =>
                DurableState.isControl(event) || event.type === type,
            );

            const next = frontierActions(events, { cursors: new Map(), snapshot });

            return [next.snapshot, [{ items: next.items, upToDate: batch.upToDate }]] as const;
          },
        ),
      );
    }),
  ).pipe(
    Stream.mapAccum(
      () => Option.none<string>(),
      (observed, batch) => {
        let current = observed;

        for (const item of batch.items) {
          if (
            FrontierItem.$is("Reset")(item) ||
            (FrontierItem.$is("Removed")(item) && item.stream === source) ||
            (FrontierItem.$is("Snapshot")(item) && !item.streams.has(source))
          )
            current = Option.none();
          else if (FrontierItem.$is("Dirty")(item) && item.stream === source)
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
