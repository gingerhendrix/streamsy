import { Array, Context, Effect, type Function, Layer, Option, Predicate, Stream } from "effect";
import { checkWriteOwner } from "../internal/owner.ts";
import { newOwnerId } from "../internal/storage-owner.ts";
import { StorageOwner, type OwnerId } from "../storage/owner.ts";
import { type Offset, StreamId } from "../schema/index.ts";
import { ForkSourceNotFound } from "../protocol/errors.ts";
import type { EncodeFault, InvalidStreamParams, StreamsFault } from "../fault.ts";
import { resolveParams } from "../internal/stream-params.ts";
import { StreamsReader, StreamsWriter, type Reader, type Writer } from "../protocol/tags.ts";
import type { AppendResult, CreateResult, HeadResult, TrimResult } from "../protocol/results.ts";
import type {
  AppendCallOptions,
  CreateOptions,
  ReadOptions,
  ReadNextOptions,
  TrimOptions,
} from "../protocol/options.ts";

import { isSingletonRoute, templatesOverlap } from "./route-internal.ts";
import * as Route from "./route.ts";
import * as StreamAddress from "./address.ts";
import * as DurableState from "./durable-state.ts";
import * as Streams from "./streams.ts";
import { replaceOptions, type CompactOptions } from "./stored.ts";

export { Stored, type CompactOptions } from "./stored.ts";

/** The protocol wires that `bind` gives each declaration, and the owner that stores them. */
interface Wires {
  readonly reader: Reader<StreamsFault>;
  readonly writer: Writer<StreamsFault>;
  readonly owner: OwnerId;
  /** False when the wires came without a `StorageOwner`, as remote wires do. */
  readonly knownOwner: boolean;
}

const templateOf = (route: Route.Matcher): string | undefined => {
  if (!("template" in route)) return undefined;
  const template = route.template;

  if (!Predicate.isString(template)) return undefined;

  return template.length > 0 ? template : undefined;
};

/** Template streams must have disjoint id grammars. Custom routes use declaration order. */
function checkNoOverlap(routes: ReadonlyArray<Route.Matcher>): void {
  const templates = Array.flatMap(routes, (route) => {
    const template = templateOf(route);

    return template === undefined ? [] : [template];
  });

  for (const [index, template] of templates.entries())
    for (const other of templates.slice(index + 1))
      if (templatesOverlap(template, other))
        throw new RangeError(`stream route templates overlap: ${template} and ${other}`);
}

/** The guarded wire of one declaration over one protocol graph, and the Context that holds it. */
interface Wired {
  readonly owner: OwnerId;
  readonly wire: Reader<StreamsFault> & Writer<StreamsFault>;
  readonly context: Context.Context<StreamsReader | StreamsWriter>;
  /** True for a State declaration. Its handles have the `StateOperations`, others `FactOperations`. */
  readonly state: boolean;
}

/** Guard a protocol graph's wires for one route, with the ownership guard on writes. */
function wireRoute<P, A, RD, RE>(route: Route.StreamRoute<P, A, RD, RE>, services: Wires): Wired {
  const { owner, knownOwner } = services;

  const write = <Value, E, R>(id: string, run: () => Effect.Effect<Value, E, R>) =>
    checkWriteOwner(owner, id, knownOwner).pipe(Effect.andThen(Effect.suspend(run)));

  const own = <Value, E, R>(
    id: string,
    run: () => Effect.Effect<Value, E, R>,
  ): Effect.Effect<Value, E, R> =>
    Effect.suspend(() =>
      route.match(id)
        ? run()
        : Effect.die(new RangeError(`${id} is outside stream ${route.template}`)),
    );

  const wire: Reader<StreamsFault> & Writer<StreamsFault> = {
    head: (id) => own(id, () => services.reader.head(id)),
    read: (id, options) => own(id, () => services.reader.read(id, options)),
    readNext: (id, options) => own(id, () => services.reader.readNext(id, options)),
    create: (id, options) =>
      write(id, () =>
        own(id, () =>
          options?.forkedFrom === undefined
            ? services.writer.create(id, options)
            : route.match(options.forkedFrom)
              ? services.writer.create(id, options)
              : Effect.fail(
                  new ForkSourceNotFound({ id, source: StreamId.make(options.forkedFrom) }),
                ),
        ),
      ),
    fork: (id, source, options) =>
      write(id, () =>
        own(id, () =>
          route.match(source)
            ? services.writer.fork(id, source, options)
            : Effect.fail(new ForkSourceNotFound({ id, source })),
        ),
      ),
    append: (id, options) => write(id, () => own(id, () => services.writer.append(id, options))),
    remove: (id) => write(id, () => own(id, () => services.writer.remove(id))),
    compact: (id, options) => write(id, () => own(id, () => services.writer.compact(id, options))),
    trim: (id, options) => write(id, () => own(id, () => services.writer.trim(id, options))),
    replace: (id, options) => write(id, () => own(id, () => services.writer.replace(id, options))),
  };

  const context = Context.make(StreamsReader, wire).pipe(Context.add(StreamsWriter, wire));

  return { owner, wire, context, state: "collections" in route };
}

/** Build the handle of one stream. `address` fails with `E` when its params cannot form an id. */
function wireHandle<A, E, RD, RE, Addr extends StreamAddress.StreamAddress<A, RD, RE>>(
  wired: Wired,
  address: Effect.Effect<Addr, E>,
): StreamHandle<A, E, RD, RE, Addr> & OperationsOf<Addr, E> {
  const { owner, wire, context } = wired;

  const stateOperations: StateOperations<E> = {
    compact: (options) => address.pipe(Effect.flatMap(({ id }) => wire.compact(id, options))),
  };

  const factOperations: FactOperations<A, E, RD, RE> = {
    trim: (options) => address.pipe(Effect.flatMap(({ id }) => wire.trim(id, options))),
    compact: (options) =>
      address.pipe(
        Effect.flatMap((bound) => wire.replace(bound.id, replaceOptions(bound, options))),
      ),
  };

  const run = <Value, E2, R>(
    f: (address: StreamAddress.StreamAddress<A, RD, RE>) => Effect.Effect<Value, E2, R>,
  ): Effect.Effect<Value, E2 | E, Exclude<R, StreamsReader | StreamsWriter>> =>
    address.pipe(Effect.flatMap(f), Effect.provide(context));

  const stream = <Value, E2, R>(
    f: (address: StreamAddress.StreamAddress<A, RD, RE>) => Stream.Stream<Value, E2, R>,
  ): Stream.Stream<Value, E2 | E, Exclude<R, StreamsReader | StreamsWriter>> =>
    Stream.unwrap(address.pipe(Effect.map(f))).pipe(Stream.provideContext(context));

  const handle = {
    owner,
    wire,
    address,
    create: (options?: Omit<CreateOptions, "contentType">) =>
      run((bound) => Streams.create(bound, options)),
    append: <const O extends AppendCallOptions = {}>(
      items: Streams.AppendItems<A, O>,
      options?: O,
    ) => run((bound) => Streams.append(bound, items, options)),
    read: (options?: ReadOptions) => stream((bound) => Streams.read(bound, options)),
    fold: <S>(initial: Function.LazyArg<S>, f: (state: S, item: A) => S, options?: ReadOptions) =>
      run((bound) => Streams.fold(bound, initial, f, options)),
    collect: (options?: ReadOptions) => run((bound) => Streams.collect(bound, options)),
    decide: <S, B, E2, R>(spec: Streams.DecideSpec<A, S, B, E2, R>) =>
      run((bound) => Streams.decide(bound, spec)),
    follow: (options?: Streams.FollowOptions) => stream((bound) => Streams.follow(bound, options)),
    readNext: (options: ReadNextOptions) => run((bound) => Streams.readNext(bound, options)),
    head: () => address.pipe(Effect.flatMap(({ id }) => wire.head(id))),
    remove: () => address.pipe(Effect.flatMap(({ id }) => wire.remove(id))),
  } satisfies StreamHandle<A, E, RD, RE, Addr>;

  // SAFETY: `state` is true exactly for a route with `collections`, whose address type `Addr`
  // carries them, so it follows the condition of `OperationsOf`.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the route kind decides both the value and the type, as stated above.
  return { ...handle, ...(wired.state ? stateOperations : factOperations) } as typeof handle &
    OperationsOf<Addr, E>;
}

/** Build the service of a stream with params: `at(params)` gives the handle of one stream. */
function wireFamily<P, A, RD, RE, Addr extends StreamAddress.StreamAddress<A, RD, RE>>(
  route: Route.StreamRoute<P, A, RD, RE>,
  wired: Wired,
  bindAddress: (params: P) => Addr,
): StreamFamily<P, A, RD, RE, Addr> {
  const { owner, wire } = wired;

  return {
    owner,
    wire,
    at: (params: P) => {
      // Bind inside the Effect, so a bad value fails with `InvalidStreamParams` and `at` never throws.
      const address = resolveParams(() => bindAddress(params));

      return {
        ...wireHandle(wired, address),
        fork: (source: P, options?: Omit<CreateOptions, "contentType" | "forkedFrom">) =>
          Effect.all([address, resolveParams(() => route.address(source))]).pipe(
            Effect.flatMap(([target, from]) =>
              wire.fork(target.id, from.id, { ...options, contentType: target.contentType }),
            ),
          ),
      } satisfies ForkableStreamHandle<P, A, RD, RE, Addr>;
    },
  } satisfies StreamFamily<P, A, RD, RE, Addr>;
}

/**
 * One stream, with named failures for each toolkit call. No method takes params: the handle
 * already names its stream. `E` is `never` for a singleton stream and `InvalidStreamParams`
 * for the handle from `at(params)` of a stream with params. `Addr` is the address type, the
 * type of the class's `address(params)` for the handle of a stream class.
 */
export interface StreamHandle<
  A,
  E = never,
  RD = never,
  RE = never,
  Addr extends StreamAddress.StreamAddress<A, RD, RE> = StreamAddress.StreamAddress<A, RD, RE>,
> {
  readonly owner: OwnerId;
  readonly wire: Reader<StreamsFault> & Writer<StreamsFault>;
  /** The address of this stream. Fails with `E` when its params cannot form a stream id. */
  readonly address: Effect.Effect<Addr, E>;
  readonly create: (
    options?: Omit<CreateOptions, "contentType">,
  ) => Effect.Effect<CreateResult, Streams.CreateFailure | E>;
  readonly append: <const O extends AppendCallOptions = {}>(
    items: Streams.AppendItems<A, O>,
    options?: O,
  ) => Effect.Effect<AppendResult, Streams.AppendFailure<O> | E, RE>;
  readonly read: (
    options?: ReadOptions,
  ) => Stream.Stream<Streams.Batch<A>, Streams.ReadFailure | E, RD>;
  readonly fold: <S>(
    initial: Function.LazyArg<S>,
    f: (state: S, item: A) => S,
    options?: ReadOptions,
  ) => Effect.Effect<Streams.Folded<S>, Streams.ReadFailure | E, RD>;
  readonly collect: (
    options?: ReadOptions,
  ) => Effect.Effect<Streams.Collected<A>, Streams.ReadFailure | E, RD>;
  readonly decide: <S, B, E2, R>(
    spec: Streams.DecideSpec<A, S, B, E2, R>,
  ) => Effect.Effect<
    Streams.Decided<B>,
    Streams.ReadFailure | Streams.AppendFailure<{ expectedOffset: Offset }> | E | E2,
    RD | RE | R
  >;
  readonly follow: (
    options?: Streams.FollowOptions,
  ) => Stream.Stream<Streams.Batch<A>, Streams.FollowFailure | E, RD>;
  readonly readNext: (
    options: ReadNextOptions,
  ) => Effect.Effect<Streams.LiveBatch<A>, Streams.FollowFailure | E, RD>;
  // oxlint-disable-next-line effecttsgo/lazy-effect -- Every handle operation is a call, as on the service before it.
  readonly head: () => Effect.Effect<HeadResult, Streams.HeadFailure | E>;
  // oxlint-disable-next-line effecttsgo/lazy-effect -- Every handle operation is a call, as on the service before it.
  readonly remove: () => Effect.Effect<void, Streams.RemoveFailure | E>;
}

/** What the handle of a `Streamsy.state` declaration can do beside the `StreamHandle` methods. */
export interface StateOperations<E = never> {
  /**
   * Remove the messages at or below `through` and store a snapshot of the rows at that offset
   * in their place. The tail, `closed` and the TTL do not change, and appends go on meanwhile.
   * A reader whose cursor is below the cut then fails with `OffsetGone`, as after a trim, and
   * starts again from `"-1"`, which gives the snapshot and then the later messages. A caught-up
   * reader sees nothing. Repeating a call removes nothing and succeeds.
   *
   * Fails with `InvalidTrimRequest` when `through` is not a message offset of the stream, when
   * a snapshot is open at `through`, or when the stream has a fork or is one. A stream over
   * `RemoteStreams` fails with `NotSupported`.
   */
  readonly compact: (options: TrimOptions) => Effect.Effect<TrimResult, Streams.TrimFailure | E>;
}

/**
 * What the handle of a declaration that is not `Streamsy.state` can do beside the `StreamHandle`
 * methods. Both remove messages. A reader whose cursor is below the cut then fails with
 * `OffsetGone` and starts again from `"-1"`. The tail, `closed` and the TTL do not change, and
 * appends go on meanwhile. Repeating a call removes nothing and succeeds.
 *
 * Both fail with `InvalidTrimRequest` when `through` is not a message offset of the stream, or
 * when the stream has a fork or is one. A stream over `RemoteStreams` fails with `NotSupported`.
 */
export interface FactOperations<A, E = never, RD = never, RE = never> {
  /** Remove the messages at or below `through`. */
  readonly trim: (options: TrimOptions) => Effect.Effect<TrimResult, Streams.TrimFailure | E>;
  /**
   * Remove the messages at or below `through` and store the messages that `replace` returns in
   * their place. If `replace` fails, the call fails with its error and the stream is unchanged.
   */
  readonly compact: <E2, R>(
    options: CompactOptions<A, E2, R>,
  ) => Effect.Effect<TrimResult, Streams.TrimFailure | EncodeFault | E | E2, RD | RE | R>;
}

/** `StateOperations` for the address of a State declaration, and `FactOperations` for another one. */
export type OperationsOf<Addr, E> = Addr extends {
  readonly collections: DurableState.Collections;
}
  ? StateOperations<E>
  : Addr extends StreamAddress.StreamAddress<infer A, infer RD, infer RE>
    ? FactOperations<A, E, RD, RE>
    : unknown;

/** The handle from `at(params)`: one stream of a declaration with params, which can fork. */
export interface ForkableStreamHandle<
  P,
  A,
  RD = never,
  RE = never,
  Addr extends StreamAddress.StreamAddress<A, RD, RE> = StreamAddress.StreamAddress<A, RD, RE>,
> extends StreamHandle<A, InvalidStreamParams, RD, RE, Addr> {
  /** Create this stream as a fork of `source`, another stream of the same declaration. */
  readonly fork: (
    source: P,
    options?: Omit<CreateOptions, "contentType" | "forkedFrom">,
  ) => Effect.Effect<CreateResult, Streams.CreateFailure | InvalidStreamParams>;
}

/**
 * The service of a stream with params. `at(params)` gives the handle of one stream and never
 * throws: each method of the handle fails with `InvalidStreamParams` when `params` cannot form
 * a stream id.
 */
export interface StreamFamily<
  P,
  A,
  RD = never,
  RE = never,
  Addr extends StreamAddress.StreamAddress<A, RD, RE> = StreamAddress.StreamAddress<A, RD, RE>,
> {
  readonly owner: OwnerId;
  readonly wire: Reader<StreamsFault> & Writer<StreamsFault>;
  readonly at: (
    params: P,
  ) => ForkableStreamHandle<P, A, RD, RE, Addr> & OperationsOf<Addr, InvalidStreamParams>;
}

/** The service of a singleton stream. `singleton` is the handle of its one stream. */
export interface StreamSingleton<
  A,
  RD = never,
  RE = never,
  Addr extends StreamAddress.StreamAddress<A, RD, RE> = StreamAddress.StreamAddress<A, RD, RE>,
> {
  readonly owner: OwnerId;
  readonly wire: Reader<StreamsFault> & Writer<StreamsFault>;
  readonly singleton: StreamHandle<A, never, RD, RE, Addr> & OperationsOf<Addr, never>;
}

/**
 * The service of a stream: `singleton` for a singleton stream, `at(params)` otherwise. `Addr` is
 * the address type of each handle.
 */
export type StreamService<
  P,
  A,
  RD,
  RE,
  Template extends string,
  Addr extends StreamAddress.StreamAddress<A, RD, RE> = StreamAddress.StreamAddress<A, RD, RE>,
> =
  Route.IsSingleton<Template> extends true
    ? StreamSingleton<A, RD, RE, Addr>
    : StreamFamily<P, A, RD, RE, Addr>;

/** An address names one stream. It holds no data. It is not an Effect `Ref`. */
export type Address<A, R, RD = never, RE = never> = StreamAddress.StreamAddress<A, RD, RE> & {
  readonly stream: Context.Key<
    R,
    { readonly owner: OwnerId; readonly wire: Reader<StreamsFault> & Writer<StreamsFault> }
  >;
};

/** The address type a declaration binds to: its route's address plus the service key. */
type Bound<Self, P, A, RD, RE, R extends Route.StreamRoute<P, A, RD, RE>> = ReturnType<
  R["address"]
> &
  Address<A, Self, RD, RE>;

/**
 * The address static of a stream class, `address`. It replaces the route's `address` and adds
 * the service key. A singleton stream takes no params and returns one cached object.
 */
export type Bindings<Self, P, A, RD, RE, R extends Route.StreamRoute<P, A, RD, RE>> =
  Route.IsSingleton<R["template"]> extends true
    ? {
        /** The address of this singleton stream. One cached object per declaration. */
        readonly address: (params?: P) => Bound<Self, P, A, RD, RE, R>;
      }
    : {
        /**
         * Build the address for `params`. Throws a `RangeError` when a param value cannot form a
         * stream id; its `cause` is the `InvalidStreamParams`. For a request value, use the
         * handle's `address`, which fails with `InvalidStreamParams`.
         */
        readonly address: (params: P) => Bound<Self, P, A, RD, RE, R>;
      };

export type Class<
  Self,
  Name extends string,
  P,
  A,
  RD,
  RE,
  R extends Route.StreamRoute<P, A, RD, RE>,
> = Context.ServiceClass<
  Self,
  `@streamsy/core/Stream/${Name}`,
  StreamService<P, A, RD, RE, R["template"], Bound<Self, P, A, RD, RE, R>>
> &
  Omit<R, "address"> &
  Bindings<Self, P, A, RD, RE, R>;

/**
 * Names are global Context identities, including across separate providers.
 * Use an application namespace for distinct streams. Reusing a name intentionally
 * aliases the service; providers cannot detect collisions in other Layer graphs.
 * Wildcard is reserved for the built-in catch-all and its intentional aliases.
 */
function define<Self>() {
  return <const Name extends string, P, A, RD, RE, R extends Route.StreamRoute<P, A, RD, RE>>(
    name: Name,
    route: R & Route.StreamRoute<P, A, RD, RE>,
  ): Class<Self, Name, P, A, RD, RE, R> => {
    const key: `@streamsy/core/Stream/${Name}` = `@streamsy/core/Stream/${name}`;

    const service = Context.Service<
      Self,
      StreamService<P, A, RD, RE, R["template"], Bound<Self, P, A, RD, RE, R>>
    >()(key);

    const address = (params: P): Bound<Self, P, A, RD, RE, R> => {
      const bound: unknown = Object.assign(route.address(params), { stream: service });

      // SAFETY: the route returns its declared address, including State collections; only its key is added.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the generic route retains its exact address subtype at runtime.
      return bound as Bound<Self, P, A, RD, RE, R>;
    };

    // The compiled template decides, never an argument: a template route without `:name`.
    const singleton = isSingletonRoute(route)
      ? // SAFETY: a template without `:name` has no codecs, so its params are the empty record.
        // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the route of a singleton template reads no param.
        Option.some(address({} as P))
      : Option.none<Bound<Self, P, A, RD, RE, R>>();

    const make = (services: Wires) => {
      const wired = wireRoute(route, services);

      return Option.match(singleton, {
        onNone: () => wireFamily(route, wired, address),
        onSome: (cached) =>
          ({
            owner: wired.owner,
            wire: wired.wire,
            singleton: wireHandle(wired, Effect.succeed(cached)),
          }) satisfies StreamSingleton<A, RD, RE, Bound<Self, P, A, RD, RE, R>>,
      });
    };

    const declared = Object.defineProperty(service, metadataKey, { value: { route, make } });

    // `statics` comes last, so its `address` replaces the route's and adds the service key.
    const statics = Option.match(singleton, {
      onNone: () => ({ address }),
      onSome: (cached) => ({ address: (_params?: P) => cached }),
    });

    const value: unknown = Object.assign(declared, route, statics);

    // SAFETY: `statics.address` ignores its params and returns the cached address exactly when the
    // template names no parameter, which is the case `Bindings` and `StreamService` select from
    // the same template.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the address static follows the compiled template, as stated above.
    return value as Class<Self, Name, P, A, RD, RE, R>;
  };
}

export type JsonClass<
  Self,
  Name extends string,
  T extends string,
  C extends Route.ParamCodecs,
  A,
  I,
  RD,
  RE,
> = Class<
  Self,
  Name,
  Route.Params<C>,
  A,
  RD,
  RE,
  ReturnType<typeof Route.json<T, C, A, I, RD, RE>>
>;

export const json =
  <Self>() =>
  <
    const Name extends string,
    const T extends string,
    C extends Route.ParamCodecs = {},
    A = never,
    I = never,
    RD = never,
    RE = never,
  >(
    name: Name,
    ...args: Parameters<typeof Route.json<T, C, A, I, RD, RE>>
  ): JsonClass<Self, Name, T, C, A, I, RD, RE> =>
    define<Self>()(name, Route.json<T, C, A, I, RD, RE>(...args));

export type StateClass<
  Self,
  Name extends string,
  T extends string,
  C extends Route.ParamCodecs,
  Collections extends DurableState.Collections,
> = Class<
  Self,
  Name,
  Route.Params<C>,
  DurableState.CollectionsEvent<Collections>,
  DurableState.CollectionsDecodingServices<Collections>,
  DurableState.CollectionsEncodingServices<Collections>,
  ReturnType<typeof Route.state<T, C, Collections>>
>;

export const state =
  <Self>() =>
  <
    const Name extends string,
    const T extends string,
    C extends Route.ParamCodecs = {},
    const Collections extends DurableState.Collections = {},
  >(
    name: Name,
    ...args: Parameters<typeof Route.state<T, C, Collections>>
  ): StateClass<Self, Name, T, C, Collections> =>
    define<Self>()(name, Route.state<T, C, Collections>(...args));

export type BytesClass<
  Self,
  Name extends string,
  T extends string,
  C extends Route.ParamCodecs,
> = Class<
  Self,
  Name,
  Route.Params<C>,
  Uint8Array,
  never,
  never,
  ReturnType<typeof Route.bytes<T, C>>
>;

export const bytes =
  <Self>() =>
  <const Name extends string, const T extends string, C extends Route.ParamCodecs = {}>(
    name: Name,
    ...args: Parameters<typeof Route.bytes<T, C>>
  ): BytesClass<Self, Name, T, C> =>
    define<Self>()(name, Route.bytes<T, C>(...args));

export type CustomClass<Self, Name extends string, P, A, RD, RE> = Class<
  Self,
  Name,
  P,
  A,
  RD,
  RE,
  ReturnType<typeof Route.custom<P, A, RD, RE>>
>;

export const custom =
  <Self>() =>
  <const Name extends string, P, A, RD, RE>(
    name: Name,
    options: Parameters<typeof Route.custom<P, A, RD, RE>>[0],
  ): CustomClass<Self, Name, P, A, RD, RE> =>
    define<Self>()(name, Route.custom(options));

const metadataKey = Symbol.for("@streamsy/core/Stream/metadata");

interface Metadata {
  readonly route: Route.Matcher;
  readonly make: (services: Wires) => {
    readonly owner: OwnerId;
    readonly wire: Reader<StreamsFault> & Writer<StreamsFault>;
  };
}

function declaration(key: Any): Metadata {
  // SAFETY: define installs this inherited symbol on every declaration, including across package copies.
  const value = (key as Any & { readonly [metadataKey]?: Metadata })[metadataKey];

  if (value === undefined) throw new TypeError(`Unknown stream declaration: ${key.key}`);

  return value;
}

export class Wildcard extends define<Wildcard>()(
  "Wildcard",
  Route.custom({
    parse: (id: string) => Option.some({ id }),
    address: ({ id }: { readonly id: string }) => StreamAddress.bytes(id),
  }),
) {}

/** Class instances carry Effect's service marker; individual Self types remain on each key. */
export interface StreamIdentifier {
  readonly [Context.ServiceTypeId]: typeof Context.ServiceTypeId;
}

/** The provider and HTTP boundary need only the wire and the route grammar. */
export interface Any extends Context.Key<
  StreamIdentifier,
  { readonly owner: OwnerId; readonly wire: Reader<StreamsFault> & Writer<StreamsFault> }
> {
  readonly template: string;
  readonly match: (id: string) => boolean;
}

export type Identifiers<Keys extends ReadonlyArray<Any>> = Keys[number]["Identifier"];

export function checkStreams(keys: ReadonlyArray<Any>): void {
  const templates = new Set<string>();
  const names = new Set<string>();

  for (const [index, key] of keys.entries()) {
    if (names.has(key.key)) throw new RangeError(`duplicate stream name: ${key.key}`);
    names.add(key.key);

    if (key.template !== "" && templates.has(key.template))
      throw new RangeError(`duplicate stream template: ${key.template}`);
    templates.add(key.template);

    if (key.key === Wildcard.key && index !== keys.length - 1)
      throw new RangeError("Wildcard must be last");
  }

  checkNoOverlap(Array.map(keys, (key) => declaration(key).route));
}

/** Bind streams to their owning protocol graph. */
export function bind<A, E, R, const Keys extends ReadonlyArray<Any>>(
  graph: Layer.Layer<A | StreamsReader | StreamsWriter, E, R>,
  streams: Group<Keys>,
): Layer.Layer<Identifiers<Keys>, E, R>;
export function bind<E, R, const Keys extends ReadonlyArray<Any>>(
  source: Layer.Layer<StreamsReader | StreamsWriter, E, R>,
  streams: Group<Keys>,
) {
  const keys = streams.streams;
  checkStreams(keys);

  const bindContext = (wires: Wires) => {
    let context = Context.empty();

    for (const key of keys) {
      context = Context.add(context, key, declaration(key).make(wires));
    }

    // SAFETY: each stream comes from its factory.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the loop installs every key in Keys; Context.empty cannot infer a dynamic tuple.
    return context as Context.Context<Identifiers<Keys>>;
  };

  return source.pipe(
    Layer.flatMap((context) =>
      Layer.syncContext(() =>
        bindContext({
          reader: Context.get(context, StreamsReader),
          writer: Context.get(context, StreamsWriter),
          ...Option.match(Context.getOption(context, StorageOwner), {
            // Wires without an owner in the graph, such as remote wires, are their own owner.
            onNone: () => ({ owner: newOwnerId("remote"), knownOwner: false }),
            onSome: (owner) => ({ owner: owner.id, knownOwner: true }),
          }),
        }),
      ),
    ),
  );
}

/**
 * `bind` for a local protocol graph: the streams, each with its `Streamsy.Owned` marker,
 * as a storage layer's own `layer(group)` gives. Use it when a host binds several groups
 * over one protocol layer that it was given, such as `BunStorage.layerProtocol(options)`.
 *
 * `protocol` must provide the `StorageOwner` whose storage its reader and writer use.
 * A `layerProtocol` of a storage package does. A remote protocol provides no owner, so
 * it is a compile error here: bind it with `bind`. The types cannot check that a reader
 * and writer merged with an owner by hand use that owner's storage. `Owned` has no
 * runtime value, and the projection still checks each stream's owner.
 */
export function bindOwned<A, E, R, const Keys extends ReadonlyArray<Any>>(
  protocol: Layer.Layer<A | StreamsReader | StreamsWriter | StorageOwner, E, R>,
  streams: Group<Keys>,
): Layer.Layer<Host<Group<Keys>>, E, R>;
export function bindOwned<E, R>(
  protocol: Layer.Layer<StreamsReader | StreamsWriter | StorageOwner, E, R>,
  streams: Group,
) {
  return bind(protocol, streams);
}

export interface Group<Keys extends ReadonlyArray<Any> = ReadonlyArray<Any>> {
  readonly streams: Keys;
}

export type Services<G extends Group> = G["streams"][number]["Identifier"];

declare const OwnedTypeId: unique symbol;

/**
 * A marker with no runtime value: the stream service `S` is on the storage owner of the
 * context. A local storage layer gives one for each stream of its group, through `Host`.
 * `RemoteStreams.layer`, `Protocol.bind` and object links give none. A transactional
 * projection output, a routed output and a `ProjectionWakeup.attach` trigger require it,
 * so a wiring that puts one of them on another owner is a compile error.
 */
export interface Owned<S> {
  readonly [OwnedTypeId]: (_: S) => S;
}

/** One `Owned` marker for each service in the union `S`. */
export type OwnedEach<S> = S extends unknown ? Owned<S> : never;

/** What every local host Layer gives for a group: its stream services and their `Owned` markers. */
export type Host<G extends Group> = Services<G> | OwnedEach<Services<G>>;

export function group<const Keys extends ReadonlyArray<Any>>(...keys: Keys): Group<Keys> {
  checkStreams(keys);

  return Object.freeze({ streams: Object.freeze(keys) });
}
