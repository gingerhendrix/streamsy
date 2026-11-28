import { Query as UiQuery } from "@effect/ui";
import { Array, Effect, Option, Schema, Stream, type Duration, type Layer } from "effect";
import type { EntryHandle } from "../circuit.ts";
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
import { Registry, type Watched } from "./registry.ts";

export type Result<Row> = SyncResult<ReadonlyArray<Row>>;

type Codecs = Readonly<Record<string, UiQuery.Service.NoServices>>;

type Options<C extends Codecs> = {
  readonly args: C;
  readonly idleTimeToLive?: Duration.Input;
};

interface LiveQuery<Self, Name extends string, A extends Schema.Top, R> extends UiQuery.Service<
  Self,
  Name,
  A,
  Schema.Codec<SyncResult<R>>,
  typeof Failure
> {
  readonly liveLayer: Layer.Layer<Self, never, Engine | Registry>;
}

const first = <R>(entry: EntryHandle<R>) =>
  Effect.flatMap(entry.current, (current) =>
    Option.match(current, {
      onSome: Effect.succeed,
      onNone: () =>
        entry.results.pipe(
          Stream.runHead,
          Effect.flatMap(
            Option.match({
              onSome: Effect.succeed,
              onNone: () => Effect.fail(new Failure({ reason: "Live query entry closed" })),
            }),
          ),
        ),
    }),
  );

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

    const base = UiQuery.Service<Self>()(name, {
      args: options.args,
      success,
      error: Failure,
      staleTime: "Infinity",
      idleTimeToLive: options.idleTimeToLive,
    });

    const liveLayer = base.toLayer(
      Effect.gen(function* () {
        const engine = yield* Engine;
        const registry = yield* Registry;

        const watched: (Watched & {
          readonly target: UiQuery.EntryTarget;
          readonly handle: EntryHandle<R>;
        })[] = [];

        return (args) =>
          Effect.gen(function* () {
            const selected = yield* registry.lock.withPermit(
              Effect.uninterruptible(
                Effect.gen(function* () {
                  const existing = Array.findFirst(watched, ({ target }) =>
                    UiQuery.invalidatesEntry({ invalidates: [target] }, base, args),
                  );

                  if (Option.isSome(existing)) return existing.value;

                  // SAFETY: Both services read the same decoded argument fields.
                  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
                  const handle = yield* engine.entry(definition, args as Args<C>);

                  const entry: (typeof watched)[number] = {
                    target: base.entry(args),
                    handle,
                    read: undefined,
                    current: handle.current,
                    dirty: false,
                    key: handle.key,
                    invalidate: base.invalidate(args),
                    peek: base.peek(args),
                    release: Effect.sync(() => {
                      const index = watched.indexOf(entry);

                      if (index >= 0) watched.splice(index, 1);
                    }).pipe(Effect.andThen(handle.release)),
                  };

                  watched.push(entry);
                  registry.add(entry);

                  return entry;
                }),
              ),
            );

            const result = yield* first(selected.handle).pipe(Effect.mapError(cacheFailure));
            selected.read = result;

            return result;
          });
      }),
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
