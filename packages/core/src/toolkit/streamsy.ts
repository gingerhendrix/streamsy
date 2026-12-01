import { Array, Context, Effect, type Function, Layer, Option, Predicate, Stream } from "effect";
import { checkWriteOwner } from "../internal/owner.ts";
import { newOwnerId } from "../internal/storage-owner.ts";
import { StorageOwner, type OwnerId } from "../storage/owner.ts";
import { type Offset, StreamId } from "../schema/index.ts";
import { ForkSourceNotFound } from "../protocol/errors.ts";
import type { InvalidStreamParams, StreamsFault } from "../fault.ts";
import { resolveParams } from "../internal/stream-params.ts";
import { StreamsReader, StreamsWriter, type Reader, type Writer } from "../protocol/tags.ts";
import type { AppendResult, CreateResult, HeadResult } from "../protocol/results.ts";
import type {
  AppendCallOptions,
  CreateOptions,
  ReadOptions,
  ReadNextOptions,
} from "../protocol/options.ts";

import { templatesOverlap } from "./route-internal.ts";
import * as Route from "./route.ts";
import * as StreamAddress from "./address.ts";
import * as DurableState from "./durable-state.ts";
import * as Streams from "./streams.ts";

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

/** Build a stream service over one protocol graph's wires, with the ownership guard on writes. */
function wireApi<P, A, RD, RE>(
  route: Route.StreamRoute<P, A, RD, RE>,
  services: Wires,
): Api<P, A, RD, RE> {
  const { owner, knownOwner } = services;

  const write = <Value, E>(id: string, run: () => Effect.Effect<Value, E>) =>
    checkWriteOwner(owner, id, knownOwner).pipe(Effect.andThen(Effect.suspend(run)));

  const own = <Value, E>(id: string, run: () => Effect.Effect<Value, E>): Effect.Effect<Value, E> =>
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
  };

  const context = Context.make(StreamsReader, wire).pipe(Context.add(StreamsWriter, wire));

  /** Bind params inside the Effect, so a bad value fails with `InvalidStreamParams`. */
  const addressOf = (params: P) => resolveParams(() => route.address(params));

  const run = <Value, E, R>(
    params: P,
    f: (address: StreamAddress.StreamAddress<A, RD, RE>) => Effect.Effect<Value, E, R>,
  ): Effect.Effect<Value, E | InvalidStreamParams, Exclude<R, StreamsReader | StreamsWriter>> =>
    addressOf(params).pipe(Effect.flatMap(f), Effect.provide(context));

  const stream = <Value, E, R>(
    params: P,
    f: (address: StreamAddress.StreamAddress<A, RD, RE>) => Stream.Stream<Value, E, R>,
  ): Stream.Stream<Value, E | InvalidStreamParams, Exclude<R, StreamsReader | StreamsWriter>> =>
    Stream.unwrap(addressOf(params).pipe(Effect.map(f))).pipe(Stream.provideContext(context));

  return {
    owner,
    route,
    wire,
    create: (params: P, options?: Omit<CreateOptions, "contentType">) =>
      run(params, (address) => Streams.create(address, options)),
    append: <const O extends AppendCallOptions = {}>(
      params: P,
      items: Streams.AppendItems<A, O>,
      options?: O,
    ) => run(params, (address) => Streams.append(address, items, options)),
    read: (params: P, options?: ReadOptions) =>
      stream(params, (address) => Streams.read(address, options)),
    fold: <S>(
      params: P,
      initial: Function.LazyArg<S>,
      f: (state: S, item: A) => S,
      options?: ReadOptions,
    ) => run(params, (address) => Streams.fold(address, initial, f, options)),
    collect: (params: P, options?: ReadOptions) =>
      run(params, (address) => Streams.collect(address, options)),
    decide: <S, B, E, R>(params: P, spec: Streams.DecideSpec<A, S, B, E, R>) =>
      run(params, (address) => Streams.decide(address, spec)),
    follow: (params: P, options?: Streams.FollowOptions) =>
      stream(params, (address) => Streams.follow(address, options)),
    readNext: (params: P, options: ReadNextOptions) =>
      run(params, (address) => Streams.readNext(address, options)),
    head: (params: P) => addressOf(params).pipe(Effect.flatMap(({ id }) => wire.head(id))),
    remove: (params: P) => addressOf(params).pipe(Effect.flatMap(({ id }) => wire.remove(id))),
    fork: (params: P, source: P, options?: Omit<CreateOptions, "contentType" | "forkedFrom">) =>
      Effect.all([addressOf(params), addressOf(source)]).pipe(
        Effect.flatMap(([target, from]) =>
          wire.fork(target.id, from.id, { ...options, contentType: target.contentType }),
        ),
      ),
  } satisfies Api<P, A, RD, RE>;
}

/** A stream service with named failures for each toolkit call. */
export interface Api<P, A, RD = never, RE = never> {
  readonly owner: OwnerId;
  readonly route: Route.StreamRoute<P, A, RD, RE>;
  readonly wire: Reader<StreamsFault> & Writer<StreamsFault>;
  readonly create: (
    params: P,
    options?: Omit<CreateOptions, "contentType">,
  ) => Effect.Effect<CreateResult, Streams.CreateFailure | InvalidStreamParams>;
  readonly append: <const O extends AppendCallOptions = {}>(
    params: P,
    items: Streams.AppendItems<A, O>,
    options?: O,
  ) => Effect.Effect<AppendResult, Streams.AppendFailure<O> | InvalidStreamParams, RE>;
  readonly read: (
    params: P,
    options?: ReadOptions,
  ) => Stream.Stream<Streams.Batch<A>, Streams.ReadFailure | InvalidStreamParams, RD>;
  readonly fold: <S>(
    params: P,
    initial: Function.LazyArg<S>,
    f: (state: S, item: A) => S,
    options?: ReadOptions,
  ) => Effect.Effect<Streams.Folded<S>, Streams.ReadFailure | InvalidStreamParams, RD>;
  readonly collect: (
    params: P,
    options?: ReadOptions,
  ) => Effect.Effect<Streams.Collected<A>, Streams.ReadFailure | InvalidStreamParams, RD>;
  readonly decide: <S, B, E, R>(
    params: P,
    spec: Streams.DecideSpec<A, S, B, E, R>,
  ) => Effect.Effect<
    Streams.Decided<B>,
    | Streams.ReadFailure
    | Streams.AppendFailure<{ expectedOffset: Offset }>
    | InvalidStreamParams
    | E,
    RD | RE | R
  >;
  readonly follow: (
    params: P,
    options?: Streams.FollowOptions,
  ) => Stream.Stream<Streams.Batch<A>, Streams.FollowFailure | InvalidStreamParams, RD>;
  readonly readNext: (
    params: P,
    options: ReadNextOptions,
  ) => Effect.Effect<Streams.LiveBatch<A>, Streams.FollowFailure | InvalidStreamParams, RD>;
  readonly head: (
    params: P,
  ) => Effect.Effect<HeadResult, Streams.HeadFailure | InvalidStreamParams>;
  readonly remove: (params: P) => Effect.Effect<void, Streams.RemoveFailure | InvalidStreamParams>;
  readonly fork: (
    params: P,
    source: P,
    options?: Omit<CreateOptions, "contentType" | "forkedFrom">,
  ) => Effect.Effect<CreateResult, Streams.CreateFailure | InvalidStreamParams>;
}

/** An address names one stream. It holds no data. It is not an Effect `Ref`. */
export type Address<A, R, RD = never, RE = never> = StreamAddress.StreamAddress<A, RD, RE> & {
  readonly stream: Context.Key<
    R,
    { readonly owner: OwnerId; readonly wire: Reader<StreamsFault> & Writer<StreamsFault> }
  >;
};

export type Class<
  Self,
  Name extends string,
  P,
  A,
  RD,
  RE,
  R extends Route.StreamRoute<P, A, RD, RE>,
> = Context.ServiceClass<Self, `@streamsy/core/Stream/${Name}`, Api<P, A, RD, RE>> &
  R & {
    /**
     * Build the address for `params`. Throws a `RangeError` when a param value cannot form a
     * stream id; its `cause` is the `InvalidStreamParams`. Use `resolve` for request values.
     */
    readonly at: (params: P) => ReturnType<R["address"]> & Address<A, Self, RD, RE>;
    /** Build the address for `params`, or fail with `InvalidStreamParams`. Never throws. */
    readonly resolve: (
      params: P,
    ) => Effect.Effect<ReturnType<R["address"]> & Address<A, Self, RD, RE>, InvalidStreamParams>;
  };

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
    const service = Context.Service<Self, Api<P, A, RD, RE>>()(key);

    const declared = Object.defineProperty(service, metadataKey, {
      value: { route, make: (services: Wires) => wireApi(route, services) },
    });

    const at = (params: P): ReturnType<R["address"]> & Address<A, Self, RD, RE> => {
      const address: unknown = Object.assign(route.address(params), { stream: service });

      // SAFETY: the route returns its declared address, including State collections; only its key is added.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the generic route retains its exact address subtype at runtime.
      return address as ReturnType<R["address"]> & Address<A, Self, RD, RE>;
    };

    return Object.assign(declared, route, {
      at,
      resolve: (params: P) => resolveParams(() => at(params)),
    });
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
  <const Name extends string, const T extends string, C extends Route.ParamCodecs, A, I, RD, RE>(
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
    C extends Route.ParamCodecs,
    const Collections extends DurableState.Collections,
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
  <const Name extends string, const T extends string, C extends Route.ParamCodecs>(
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

export interface Group<Keys extends ReadonlyArray<Any> = ReadonlyArray<Any>> {
  readonly streams: Keys;
}

export type Services<G extends Group> = G["streams"][number]["Identifier"];

/** What every host Layer gives for a group: its stream services. */
export type Host<G extends Group> = Services<G>;

export function group<const Keys extends ReadonlyArray<Any>>(...keys: Keys): Group<Keys> {
  checkStreams(keys);

  return Object.freeze({ streams: Object.freeze(keys) });
}
