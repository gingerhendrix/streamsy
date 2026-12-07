import { Array, Order, Record } from "effect";
import type { RelationNode, RelationPlan } from "./ir/contracts.ts";
import { operatorName, viewLocation } from "./plan-name.ts";
import { deepFreeze } from "./relation.ts";

/** One collection of an input State that a circuit reads. */
export interface CircuitSource {
  /** The State class key, as in `State.key`. */
  readonly state: string;
  readonly collection: string;
}

/** An input of an operator: a source collection, or an earlier operator of the same view. */
export type CircuitOperatorInput =
  | ({ readonly kind: "source" } & CircuitSource)
  | { readonly kind: "operator"; readonly name: string };

/** One compiled operator of a circuit view. */
export interface CircuitOperator {
  /** The name that `ViewDataFault` and `PlanCheckFailed` report as `operator`, such as `top/0`. */
  readonly name: string;
  readonly kind: Exclude<RelationNode["kind"], "source">;
  /** One input, or left then right for a join or concat. */
  readonly inputs: ReadonlyArray<CircuitOperatorInput>;
}

/** One view of a circuit: the operators that compute one output collection. */
export interface CircuitView {
  /** The output name: a key of `outputs`, or `"output"` for `View.circuit`. */
  readonly output: string;
  /** The view name, which is the output collection it writes. */
  readonly view: string;
  /** In dependency order: an operator comes after its inputs. */
  readonly operators: ReadonlyArray<CircuitOperator>;
  /** What the view's rows come from: its last operator, or a source for a view with none. */
  readonly result: CircuitOperatorInput;
}

/** One output State of a circuit. */
export interface CircuitOutput {
  readonly name: string;
  /** The output State class key. */
  readonly state: string;
  /** The route params of a routed output. Absent for a fixed output. */
  readonly routeBy?: ReadonlyArray<string>;
}

/** What a circuit declaration reads, writes and computes, as plain frozen data. */
export interface CircuitDescription {
  readonly id: string;
  readonly generation: number;
  /** The hash that `ViewPlanChanged` reports as `stored` and `requested`. */
  readonly planHash: string;
  /** The circuit's param names, sorted. */
  readonly params: ReadonlyArray<string>;
  readonly sources: ReadonlyArray<CircuitSource>;
  readonly outputs: ReadonlyArray<CircuitOutput>;
  /** Sorted by output, then view. */
  readonly views: ReadonlyArray<CircuitView>;
}

/** What `declare` knows about a circuit once its plans are compiled. */
export interface CircuitFacts {
  readonly id: string;
  readonly generation: number;
  readonly hash: string;
  readonly params: ReadonlyArray<string>;
  readonly plans: Readonly<Record<string, RelationPlan>>;
  readonly sources: ReadonlyMap<
    string,
    { readonly state: { readonly key: string }; readonly collection: string }
  >;
  readonly outputs: ReadonlyArray<CircuitOutput>;
}

const bySource = Order.combine(
  Order.mapInput(Order.String, (source: CircuitSource) => source.state),
  Order.mapInput(Order.String, (source: CircuitSource) => source.collection),
);

const byView = Order.combine(
  Order.mapInput(Order.String, (view: CircuitView) => view.output),
  Order.mapInput(Order.String, (view: CircuitView) => view.view),
);

const describeView = (
  planName: string,
  plan: RelationPlan,
  sourceOf: (sourceId: string) => CircuitSource,
): CircuitView => {
  const nodes = new Map(Array.map(plan.nodes, (node) => [node.id, node]));

  const reference = (id: string): CircuitOperatorInput => {
    const node = nodes.get(id);

    if (node === undefined) throw new Error(`Missing plan node ${id} in ${planName}`);

    return node.kind === "source"
      ? { kind: "source", ...sourceOf(node.sourceId) }
      : { kind: "operator", name: operatorName(planName, node.id) };
  };

  const { output = planName, view } = viewLocation(planName);

  return {
    output,
    view,
    operators: Array.flatMap(plan.nodes, (node): ReadonlyArray<CircuitOperator> =>
      node.kind === "source"
        ? []
        : [
            {
              name: operatorName(planName, node.id),
              kind: node.kind,
              inputs: Array.map("left" in node ? [node.left, node.right] : [node.input], reference),
            },
          ],
    ),
    result: reference(plan.output),
  };
};

/** Build the frozen description of a circuit from its compiled plans. */
export const describeCircuit = (facts: CircuitFacts): CircuitDescription => {
  const sourceOf = (sourceId: string): CircuitSource => {
    const source = facts.sources.get(sourceId);

    if (source === undefined) throw new Error(`Missing circuit source ${sourceId}`);

    return { state: source.state.key, collection: source.collection };
  };

  const sources = Array.sort(
    Array.dedupeWith(
      Array.map([...facts.sources.keys()], sourceOf),
      (a: CircuitSource, b: CircuitSource) => a.state === b.state && a.collection === b.collection,
    ),
    bySource,
  );

  return deepFreeze({
    id: facts.id,
    generation: facts.generation,
    planHash: facts.hash,
    params: Array.sort(facts.params, Order.String),
    sources,
    outputs: Array.sort(
      facts.outputs,
      Order.mapInput(Order.String, (output: CircuitOutput) => output.name),
    ),
    views: Array.sort(
      Array.map(Record.toEntries(facts.plans), ([name, plan]) =>
        describeView(name, plan, sourceOf),
      ),
      byView,
    ),
  });
};
