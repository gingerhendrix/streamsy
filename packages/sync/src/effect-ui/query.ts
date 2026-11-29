import { Query as UiQuery } from "@effect/ui";
import { Effect, Option, Schema, Stream, type Duration, type Layer } from "effect";
import { Engine } from "../engine.ts";
import { Failure } from "../failure.ts";
import {
  query,
  type Args,
  type Query as SyncQuery,
  type ReaderView,
  type Result as SyncResult,
  type Rows,
  type ViewSpec,
  type Views,
} from "../query.ts";
import { cacheFailure } from "./failure.ts";

export type Result<Row> = SyncResult<ReadonlyArray<Row>>;

type Codecs = Readonly<Record<string, UiQuery.Service.NoServices>>;

type Options<C extends Codecs> = {
  readonly args: C;
  readonly idleTimeToLive?: Duration.Input;
};

interface LiveQuery<
  Self,
  Name extends string,
  A extends Schema.Top,
  R,
> extends UiQuery.StreamService<Self, Name, A, Schema.Codec<SyncResult<R>>, typeof Failure> {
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
      error: Failure,
      idleTimeToLive: options.idleTimeToLive,
    });

    // Each stream holds one engine entry until the cache closes it: on eviction,
    // invalidation or a failure. A later ask opens a new stream and a new entry.
    const liveLayer = base.toLayer(
      Effect.map(
        Engine,
        (engine) => (args) =>
          Stream.unwrap(
            Effect.gen(function* () {
              const handle = yield* Effect.acquireRelease(
                // SAFETY: Both services read the same decoded argument fields.
                // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
                engine.entry(definition, args as Args<C>),
                (entry) => entry.release,
              );

              const current = yield* handle.current;

              return Stream.concat(Stream.fromIterable(Option.toArray(current)), handle.results);
            }),
          ).pipe(Stream.mapError(cacheFailure)),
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
  function define<const Name extends string, const C extends Codecs>(
    name: Name,
    options: Options<C> &
      ({ readonly view: ViewSpec<C, ReaderView> } | { readonly views: ViewSpec<C, Views> }),
  ) {
    const make = makeQuery<Self>();

    return "view" in options
      ? make(name, options, query({ name, ...options }))
      : make(name, options, query({ name, ...options }));
  }

  return define;
};
