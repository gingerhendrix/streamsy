import { InvalidStreamParams } from "@streamsy/core";
import { ViewDataFault } from "@streamsy/views";
import { Query as UiQuery } from "effect/ui";
import { Effect, Schema, Stream, type Duration, type Layer } from "effect";
import { SyncClosed, SyncStreamFault } from "../errors.ts";
import {
  Engine,
  query,
  type Args,
  type Query as SyncQuery,
  type ReaderView,
  type Result as SyncResult,
  type Rows,
  type ViewSpec,
  type Views,
} from "../sync.ts";
import { byReference } from "./errors.ts";

/** The errors of a `Live.Query`: `Sync.EntryError` and `Sync.ResultError`. */
const QueryError = Schema.Union([SyncClosed, InvalidStreamParams, SyncStreamFault, ViewDataFault]);

type Codecs = Readonly<Record<string, UiQuery.Service.NoServices>>;

type Options<C extends Codecs> = {
  readonly args: C;
  readonly idleTimeToLive?: Duration.Input;
};

/** The `{ query }` form: a `Sync.query` value, which keeps its argument codecs. */
type Shared<C extends Codecs, R> = {
  readonly query: SyncQuery<Args<C>, R> & { readonly args: C };
  readonly idleTimeToLive?: Duration.Input;
};

interface LiveQuery<
  Self,
  Name extends string,
  A extends Schema.Top,
  R,
> extends UiQuery.StreamService<Self, Name, A, Schema.Codec<SyncResult<R>>, typeof QueryError> {
  readonly liveLayer: Layer.Layer<Self, never, Engine>;
}

const makeQuery =
  <Self>() =>
  <const Name extends string, const C extends Codecs, R>(
    name: Name,
    options: Options<C>,
    definition: SyncQuery<Args<C>, R>,
  ) => {
    // The local circuit already produced decoded JSON rows. Keep the identity codec
    // for Story and devtools, without a second row decoder.
    const success = Schema.make<Schema.Codec<SyncResult<R>>>(Schema.Unknown.ast);

    const base = UiQuery.StreamService<Self>()(name, {
      args: options.args,
      success,
      error: QueryError,
      idleTimeToLive: options.idleTimeToLive,
    });

    // Each stream holds one engine entry until the cache closes it: on eviction,
    // invalidation or a failure. A later ask opens a new stream and a new entry.
    const liveLayer = base.toLayer(
      Effect.map(
        Engine,
        (engine) => (args) =>
          // `watch` emits the entry's current result first, then one result per commit.
          // SAFETY: Both services read the same decoded argument fields.
          // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
          engine.watch(definition, args as Args<C>).pipe(Stream.mapError(byReference)),
      ),
    );

    return Object.assign(base, { liveLayer });
  };

export const Query = <Self>() => {
  function define<const Name extends string, const C extends Codecs, const V extends ReaderView>(
    name: Name,
    options: Options<C> & { readonly view: ViewSpec<C, V> },
  ): LiveQuery<Self, Name, UiQuery.Service.ArgsSchema<C>, Rows<{ readonly rows: V }>["rows"]>;
  function define<const Name extends string, const C extends Codecs, const V extends Views>(
    name: Name,
    options: Options<C> & { readonly views: ViewSpec<C, V> },
  ): LiveQuery<Self, Name, UiQuery.Service.ArgsSchema<C>, Rows<V>>;
  /** Wrap a `Sync.query` value. Headless code can pass the same value to `Sync.Engine`. */
  function define<const Name extends string, const C extends Codecs, R>(
    name: Name,
    options: Shared<C, R>,
  ): LiveQuery<Self, Name, UiQuery.Service.ArgsSchema<C>, R>;
  function define<const Name extends string, const C extends Codecs>(
    name: Name,
    options:
      | (Options<C> &
          ({ readonly view: ViewSpec<C, ReaderView> } | { readonly views: ViewSpec<C, Views> }))
      | Shared<C, unknown>,
  ) {
    const make = makeQuery<Self>();

    if ("query" in options)
      return make(
        name,
        { args: options.query.args, idleTimeToLive: options.idleTimeToLive },
        options.query,
      );

    return "view" in options
      ? make(name, options, query({ name, ...options }))
      : make(name, options, query({ name, ...options }));
  }

  return define;
};
