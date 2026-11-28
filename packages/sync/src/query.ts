import type { StreamRoute } from "@streamsy/core/protocol";
import { View, type Input, type ParameterExpressions, type Relation } from "@streamsy/views";
import { Effect, Predicate, Record, Schema } from "effect";
import type {
  LocalCircuit,
  LocalHost,
  LocalOutputChange,
  ViewFault,
  ViewDataFault,
} from "@streamsy/views";
import { outputRows } from "./output-rows.ts";
import type { SeedRow } from "./table.ts";

export type ReaderView = Pick<Relation<unknown>, "expression" | "inputs" | "rowType"> & {
  readonly routing?: never;
};

export type Views = Readonly<Record<string, ReaderView>>;

export type Rows<V extends Views> = {
  readonly [K in keyof V]: ReadonlyArray<V[K] extends { readonly rowType?: infer A } ? A : never>;
};

export type ArgCodecs = Readonly<Record<string, Schema.Top>>;

export type Args<C extends ArgCodecs> = { readonly [K in keyof C]: C[K]["Type"] };

type Expressions<C extends ArgCodecs> = ParameterExpressions<{
  readonly [K in keyof C]: Schema.Codec<C[K]["Type"], string>;
}>;

export interface Result<A> {
  readonly rows: A;
  readonly pending: boolean;
  readonly offsets: Readonly<Record<string, string>>;
}

export interface QueryCircuit<A> extends Pick<LocalCircuit<Views>, "apply" | "close" | "seeded"> {
  readonly rows: () => A;
  readonly snapshotRows: (delta: ReadonlyArray<LocalOutputChange>) => A;
}

export interface Query<A, B> {
  readonly name: string;
  readonly args: ArgCodecs;
  readonly inputs: ReadonlyMap<Input, ReadonlySet<string>>;
  readonly open: (
    host: LocalHost,
    args: A,
    seed: Iterable<SeedRow>,
  ) => Effect.Effect<QueryCircuit<B>, ViewFault | ViewDataFault>;
}

export type ViewSpec<C extends ArgCodecs, V> = V | ((params: Expressions<NoInfer<C>>) => V);

type Definition<C extends ArgCodecs> = {
  readonly name: string;
  readonly args: C;
};

export function query<const C extends ArgCodecs, const V extends ReaderView>(
  definition: Definition<C> & { readonly view: ViewSpec<C, V> },
): Query<Args<C>, Rows<{ readonly rows: V }>["rows"]>;
export function query<const C extends ArgCodecs, const V extends Views>(
  definition: Definition<C> & { readonly views: ViewSpec<C, V> },
): Query<Args<C>, Rows<V>>;
export function query<C extends ArgCodecs>(
  definition: Definition<C> &
    ({ readonly view: ViewSpec<C, ReaderView> } | { readonly views: ViewSpec<C, Views> }),
): Query<Args<C>, unknown> {
  const inputs = new Map<Input, Set<string>>();
  const single = "view" in definition;
  let names: ReadonlyArray<string> = [];

  const select = single
    ? (params: Expressions<C>): Views => ({
        rows: Predicate.isFunction(definition.view) ? definition.view(params) : definition.view,
      })
    : (params: Expressions<C>): Views =>
        Predicate.isFunction(definition.views) ? definition.views(params) : definition.views;

  // View.local evaluates this declaration once with its parameter expressions.
  // It validates the route parameter names when it compiles the resulting relations.
  const codec = Schema.fromJsonString(Schema.Unknown);

  const local = View.local<StreamRoute.ParamCodecs, Views>({
    id: definition.name,
    params: Record.map(definition.args, () => codec),
    views: (params): Views => {
      // SAFETY: View.local creates an expression per name. The expression's type
      // describes the decoded argument passed to this definition's open method.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Local parameters are never decoded by Views.
      const views = select(params as Expressions<C>);
      names = Record.keys(views);

      for (const relation of Record.values(views))
        for (const { state, collection } of relation.inputs.values()) {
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
    inputs,
    open: (host, args, seed) =>
      local.open(host, args, { seed }).pipe(
        Effect.map((circuit) => {
          const snapshot = outputRows(names);

          return {
            ...circuit,
            // Keep the single-view output in the same shape at every result.
            rows: () => (single ? circuit.rows().rows : circuit.rows()),
            snapshotRows: (delta: ReadonlyArray<LocalOutputChange>) => {
              const rows = snapshot(delta);

              return single ? rows.rows : rows;
            },
          };
        }),
      ),
  };
}
