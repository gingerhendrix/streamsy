import type { InputOffset } from "@streamsy/core";
import { View, type Input, type LocalParameterExpressions } from "@streamsy/views";
import { Effect, Predicate, Record, type Schema } from "effect";
import type { LocalCircuit, LocalHost, ViewClosed, ViewDataFault } from "@streamsy/views";
import type { SeedRow } from "./table.ts";

export type ReaderView = View.Any & {
  readonly routing?: never;
};

export type Views = Readonly<Record<string, ReaderView>>;

export type Rows<V extends Views> = {
  readonly [K in keyof V]: ReadonlyArray<View.Row<V[K]>>;
};

export type ArgCodecs = Readonly<Record<string, Schema.Top>>;

export type Args<C extends ArgCodecs> = { readonly [K in keyof C]: C[K]["Type"] };

export interface Result<A> {
  readonly rows: A;
  /** True when a pending mutation writes to a collection that the query reads. */
  readonly pending: boolean;
  /** Keyed by stream id. The same type as `Commit.offsets` and `StreamStatus.offset`. */
  readonly offsets: Readonly<Record<string, InputOffset>>;
}

export interface QueryCircuit<A> extends Pick<LocalCircuit<Views>, "apply" | "close" | "seeded"> {
  /** The committed rows. A view that no commit has changed keeps the same array. */
  readonly rows: () => A;
}

/** The engine's access to a query. The symbol is not exported from the package. */
export const QueryInternals: unique symbol = Symbol.for("@streamsy/sync/Query");

export interface QueryInternals<A, B> {
  readonly inputs: ReadonlyMap<Input, ReadonlySet<string>>;
  readonly open: (
    host: LocalHost,
    args: A,
    seed: Iterable<SeedRow>,
  ) => Effect.Effect<QueryCircuit<B>, ViewClosed | ViewDataFault>;
}

/** A query built by `Sync.query`. Pass it to `Sync.Engine` to read its views. */
export interface Query<A, B> {
  readonly name: string;
  readonly args: ArgCodecs;
  readonly [QueryInternals]: QueryInternals<A, B>;
}

export type ViewSpec<C extends ArgCodecs, V> =
  | V
  | ((params: LocalParameterExpressions<NoInfer<C>>) => V);

type Definition<C extends ArgCodecs> = {
  readonly name: string;
  readonly args: C;
};

export function query<const C extends ArgCodecs, const V extends ReaderView>(
  definition: Definition<C> & { readonly view: ViewSpec<C, V> },
): Query<Args<C>, Rows<{ readonly rows: V }>["rows"]> & { readonly args: C };
export function query<const C extends ArgCodecs, const V extends Views>(
  definition: Definition<C> & { readonly views: ViewSpec<C, V> },
): Query<Args<C>, Rows<V>> & { readonly args: C };
export function query(
  definition: Definition<ArgCodecs> &
    (
      | { readonly view: ViewSpec<ArgCodecs, ReaderView> }
      | { readonly views: ViewSpec<ArgCodecs, Views> }
    ),
): Query<Args<ArgCodecs>, unknown> {
  const inputs = new Map<Input, Set<string>>();
  const single = "view" in definition;

  // View.local evaluates this declaration once with its parameter expressions. It types them
  // from the arg schemas and never decodes the args passed to open.
  const local = View.local<ArgCodecs, Views>({
    id: definition.name,
    params: definition.args,
    views: (params): Views => {
      const views =
        "view" in definition
          ? {
              rows: Predicate.isFunction(definition.view)
                ? definition.view(params)
                : definition.view,
            }
          : Predicate.isFunction(definition.views)
            ? definition.views(params)
            : definition.views;

      for (const relation of Record.values(views))
        for (const { state, collection } of View.inputs(relation).values()) {
          const collections = inputs.get(state) ?? new Set<string>();
          collections.add(collection);
          inputs.set(state, collections);
        }

      return views;
    },
  });

  return {
    name: definition.name,
    args: definition.args,
    [QueryInternals]: {
      inputs,
      open: (host, args, seed) =>
        local.open(host, args, { seed }).pipe(
          Effect.map((circuit) => ({
            ...circuit,
            // Keep the single-view output in the same shape at every result.
            rows: () => (single ? circuit.rows().rows : circuit.rows()),
          })),
        ),
    },
  };
}
