/**
 * This oracle owns the Views circuit engine's promise that each unit leaves the
 * output relations equal to a full recompute of the plan over the current
 * source rows, and that each unit emits exactly one change for every output
 * key whose row changed, and that a unit whose input row fails rolls back. It
 * owns `src/sql/engine.ts` (`makeEngine` and the `process` it returns) and
 * every operator in `src/sql/operators.ts` and `src/sql/runtime.ts`, checked
 * on the changes that `engine.process` returns.
 *
 * ```ts
 * const engine = yield* makeEngine({ v: plan })
 * materialize(yield* engine.process(backend, ns, unit)) // → rows of fullRecompute({ plan, sources }) after the unit
 * yield* engine.process(backend, ns, unit) // → one upsert or delete per output key whose row changed, none for the rest
 * yield* engine.process(backend, ns, unit) // → returns: a valid unit never fails
 * yield* engine.process(backend, ns, [{ key: "o1", value: { id: "o1x" } }]) // → ViewDataFault KeyMismatch, nothing changes
 * yield* makeEngine(plans, false, 0) // → PlanCheckFailed invalid-option
 * ```
 *
 * Why does a top-N partition that loses its first row emit an upsert for a
 * row the unit never touched? Because the next row moves up into the limit:
 * the engine must find it in the persisted index, below rows the same unit
 * removed. An engine that reads only the changed keys emits the delete and
 * leaves the partition one row short.
 *
 * Three parts carry the answer. The integral is the stored copy of each
 * relation the plan keeps between units. The index is each sorted
 * arrangement over an integral that joins, aggregates, top-N and closure read
 * by key prefix. The overlay is the unit's own deltas, which rebuild the
 * before image of a relation after its integral has already advanced.
 *
 * Laws. For every legal plan built with the View API and every sequence of
 * units of keyed upserts and deletes over its sources, the materialized output
 * after each unit equals `fullRecompute` of the plan over the source rows after
 * that unit, value for value (incremental equals recompute; the conformance
 * suite's assertion `full recompute seed=… unit=…`, and the Views docs: "a
 * Views circuit updates only the affected keys"). For every such unit, the
 * changes `process` returns name each output key whose row changed exactly
 * once and no other key ("Each unit appends at most one change per
 * (collection, key). Unchanged rows emit nothing.", ordering-and-limits.mdx).
 * A unit of valid rows never fails (valid units commit). A unit with an
 * upsert whose key disagrees with its row's key field fails with
 * `ViewDataFault` reason `KeyMismatch` and rolls back: later units see the
 * sources as they were before it (the fault table in ordering-and-limits.mdx,
 * "Rolls back the unit"; engine.ts "Input keys must agree with their rows").
 * `makeEngine` refuses a `maxAffectedKeys` that is not a positive safe integer
 * with `PlanCheckFailed` code `invalid-option` (ordering-and-limits.mdx,
 * "Validation").
 *
 * How the oracle knows. A history is a plan design and up to eight units. The
 * design picks a source filter, then one of select, inner join, left join,
 * composite `View.key` join, grouped aggregate (count, sum, min, max, list)
 * and concat, then an optional `top` with no partition, one partition field
 * or two; or a closure forest with `maxDepth`, an optional `part`, and the
 * nearest-membership concat. Units repeat keys, delete absent keys, and mix
 * integers, k/8 fractions, decimal fractions, ±0, values near 2^53 and
 * arbitrary finite doubles. The model folds the units into source maps and
 * calls `fullRecompute`, which imports no transition operator. The driver runs
 * each unit through `engine.process` on the memory backend in an owner
 * transaction and records the materialized rows and the emitted keys.
 *
 * Limits. `normalize` (resets and snapshots), `View.circuit` bindings and
 * projection checkpoints are not driven: units enter at `engine.process`.
 * No unit runs under a `maxAffectedKeys`: the docs do not say which count
 * trips it. Data faults other than `KeyMismatch` are not generated: the model
 * cannot say which reason a row of the wrong type owes. Which of several
 * mismatched keys the fault names is left open: any of them is accepted. The
 * SQL backends are not driven; the memory backend stands for them. The model
 * reuses the production expression evaluator and key encoding, which this
 * oracle does not own.
 */
import fc from "fast-check";
import {
  differs,
  oracleProperty,
  pass,
  violation,
  type Observation,
  type Verdict,
} from "@tanstack/oracles";
import { MemoryStorage, StorageOwner, Streamsy } from "@streamsy/core";
import { CheckpointStore } from "@streamsy/projection";
import {
  Array as Arr,
  Cause,
  Clock,
  Effect,
  Exit,
  Layer,
  Option,
  Order as Ord,
  Record as Rec,
  Schema,
} from "effect";
import { makeEngine, ViewDataFault, type StateChange } from "../../src/sql/engine.ts";
import { PlanCheckFailed } from "../../src/check.ts";
import { currentBackend } from "../../src/owner-backend.ts";
import { View } from "../../src/index.ts";
import type { Input, Relation } from "../../src/view.ts";
import { compilePlan, expressionOf, type HasRelationInternals } from "../../src/relation.ts";
import {
  irOf,
  keyExpression,
  parameterReference,
  selectors,
  type AnyExpression,
  type TypedAggregateExpression,
  type TypedExpression,
} from "../../src/expression.ts";
import { canonicalJson, encodeRowKey } from "../../src/runtime/key.ts";
import type { JsonObject, RelationPlan, RowKey, SortTerm } from "../../src/ir/contracts.ts";
import { fullRecompute, type FullRecomputeInput } from "../support/full-recompute.ts";

// ---------- sources ----------

const Order = Schema.Struct({
  id: Schema.String,
  customer: Schema.String,
  region: Schema.String,
  amount: Schema.Finite,
  memo: Schema.optionalKey(Schema.String),
  bonus: Schema.optionalKey(Schema.Finite),
});

const Customer = Schema.Struct({ id: Schema.String, region: Schema.String, label: Schema.String });

const GraphNode = Schema.Struct({
  id: Schema.String,
  parent: Schema.optionalKey(Schema.String),
  part: Schema.Finite,
  other: Schema.Finite,
});

const Member = Schema.Struct({ id: Schema.String, group: Schema.String, ref: Schema.String });

class Orders extends Streamsy.state<Orders>()("Oracle/Orders", "orders", {
  collections: { row: { schema: Order, key: "id" } },
}) {}

class Customers extends Streamsy.state<Customers>()("Oracle/Customers", "customers", {
  collections: { row: { schema: Customer, key: "id" } },
}) {}

class Graph extends Streamsy.state<Graph>()("Oracle/Graph", "graph", {
  collections: { node: { schema: GraphNode, key: "id" }, member: { schema: Member, key: "id" } },
}) {}

type Order = typeof Order.Type;

type Customer = typeof Customer.Type;

const SOURCE = {
  orders: JSON.stringify([Orders.key, "row"]),
  customers: JSON.stringify([Customers.key, "row"]),
  node: JSON.stringify([Graph.key, "node"]),
  member: JSON.stringify([Graph.key, "member"]),
};

const REGIONS: Arr.NonEmptyReadonlyArray<string> = ["α", "中", "🌿", "a"];

const BONUSES: Arr.NonEmptyReadonlyArray<number> = [0, 1, 2.5, -1];

/** The value at `index`, counted around the list. */
const cycle = <A>(values: Arr.NonEmptyReadonlyArray<A>, index: number): A =>
  values[index % values.length] ?? Arr.headNonEmpty(values);

// ---------- histories ----------

type Stage =
  | "select"
  | "row"
  | "inner"
  | "left"
  | "composite"
  | "memo"
  | "reverse"
  | "aggregate"
  | "concat";

/** The plan a history runs: which operators, and which options they take. */
interface Design {
  readonly family: "orders" | "graph";
  readonly minimum: number;
  readonly requireMemo: boolean;
  readonly stage: Stage;
  readonly top: boolean;
  readonly partition: number;
  readonly descending: boolean;
  readonly limit: number;
  readonly group: number;
  readonly maxDepth: number;
  readonly part: boolean;
  readonly nearest: boolean;
  /** Expressions read circuit parameters, as `View.circuit` params do. */
  readonly param: boolean;
  /** 0: count, sum, min, max and list of amount; 1: the same without sum; 2: sum, min, max and list of the optional bonus. */
  readonly aggs: number;
  /** Top orders by 0: amount, 1: the optional bonus. */
  readonly order: number;
  /** Output keys in the State string key space, as `View.circuit` compiles them. */
  readonly stateKeys: boolean;
}

/** One keyed change. `source` 0 is orders or graph nodes, 1 is customers or members. */
interface Edit {
  readonly source: number;
  readonly key: number;
  readonly remove: boolean;
  readonly a: number;
  readonly b: number;
  readonly amount: number;
  readonly memo: number;
  readonly label: number;
  /** The optional bonus: 0..3 pick a value, 4 leaves it out. */
  readonly bonus: number;
  /** An upsert whose key disagrees with its row's key field. */
  readonly mismatch: boolean;
}

interface History {
  readonly design: Design;
  readonly units: ReadonlyArray<ReadonlyArray<Edit>>;
}

const amount = fc.oneof(
  { weight: 4, arbitrary: fc.constantFrom(-1.25, -1, -0.5, -0, 0, 0.5, 1, 1.25, 2) },
  {
    weight: 2,
    arbitrary: fc.constantFrom(
      0.1,
      0.2,
      0.3,
      -0.1,
      1e16,
      -1e16,
      2 ** 53 - 1,
      -(2 ** 53 - 1),
      2 ** 52,
    ),
  },
  // Nine rows of at most 1e300 cannot overflow a sum.
  { weight: 1, arbitrary: fc.double({ min: -1e300, max: 1e300, noNaN: true }) },
);

const edit: fc.Arbitrary<Edit> = fc.record({
  source: fc.integer({ min: 0, max: 1 }),
  key: fc.integer({ min: 0, max: 8 }),
  remove: fc.boolean(),
  a: fc.integer({ min: 0, max: 10 }),
  b: fc.integer({ min: 0, max: 3 }),
  amount,
  memo: fc.integer({ min: 0, max: 3 }),
  label: fc.integer({ min: 0, max: 2 }),
  bonus: fc.integer({ min: 0, max: 4 }),
  mismatch: fc.oneof(
    { weight: 30, arbitrary: fc.constant(false) },
    { weight: 1, arbitrary: fc.constant(true) },
  ),
});

const design: fc.Arbitrary<Design> = fc.record({
  family: fc.constantFrom<"orders" | "graph">("orders", "orders", "orders", "graph"),
  minimum: fc.constantFrom(-2, -0.5, 0, 0.5),
  requireMemo: fc.boolean(),
  stage: fc.constantFrom<Stage>(
    "select",
    "row",
    "inner",
    "left",
    "composite",
    "memo",
    "reverse",
    "aggregate",
    "concat",
  ),
  top: fc.boolean(),
  partition: fc.integer({ min: 0, max: 2 }),
  descending: fc.boolean(),
  limit: fc.integer({ min: 1, max: 4 }),
  group: fc.integer({ min: 0, max: 2 }),
  maxDepth: fc.constantFrom(1, 2, 3, 5, 64),
  part: fc.boolean(),
  nearest: fc.boolean(),
  param: fc.boolean(),
  aggs: fc.integer({ min: 0, max: 2 }),
  order: fc.integer({ min: 0, max: 1 }),
  stateKeys: fc.boolean(),
});

const history: fc.Arbitrary<History> = fc.record({
  design,
  units: fc.array(fc.array(edit, { minLength: 1, maxLength: 6 }), { minLength: 1, maxLength: 8 }),
});

// ---------- the plan: the design built with the View API, and the units as keyed changes ----------

/** The circuit parameters a parameterized design reads. */
const PARAMETERS = { minimum: -0.5, tag: "t/1", weight: 0.5 };

const PARAMETER_NAMES = Arr.sort(Rec.keys(PARAMETERS), Ord.String);

const P = {
  minimum: parameterReference<number>("minimum"),
  tag: parameterReference<string>("tag"),
  weight: parameterReference<number>("weight"),
};

interface Plan {
  readonly design: Design;
  readonly plans: Readonly<Record<string, RelationPlan>>;
  readonly parameters: typeof PARAMETERS | undefined;
  readonly units: ReadonlyArray<ReadonlyArray<StateChange>>;
}

const compiled = (d: Design, name: string, relation: HasRelationInternals): RelationPlan =>
  compilePlan(name, expressionOf(relation), d.param ? PARAMETER_NAMES : []);

const linkOrder = View.fn(
  "oracle-link-order",
  1,
  ({ account, ...order }: Order & { readonly account?: Customer }) =>
    account === undefined ? order : { ...order, accountLabel: account.label },
);

/** What `top` reads from a row: two partition fields, the ranked value and the tie-break. */
interface Ranking {
  readonly region: AnyExpression;
  /** The second partition field; a one-field partition when absent. */
  readonly second: AnyExpression | undefined;
  readonly value: TypedExpression<number>;
  readonly tie: SortTerm;
}

/** A `top` over `relation` with the design's partition, direction and limit. */
function ranked<Row, Inputs extends Input>(
  d: Design,
  relation: Relation<Row, Inputs>,
  ranking: (row: TypedExpression<Row>) => Ranking,
) {
  const by = (row: TypedExpression<Row>) => {
    const { value, tie } = ranking(row);

    return [d.descending ? value.desc() : value.asc(), tie];
  };

  if (d.partition === 0) return relation.top({ by, limit: d.limit });

  const partitionBy = (row: TypedExpression<Row>) => {
    const { region, second } = ranking(row);

    return d.partition === 1 || second === undefined ? region : [region, second];
  };

  return relation.top({ partitionBy, by, limit: d.limit });
}

/** The ranking of an order-like row. Rows without a bonus rank as -5 under `order` 1. */
const orderRanking =
  (d: Design) =>
  (row: {
    readonly id: TypedExpression<string>;
    readonly customer: TypedExpression<string>;
    readonly region: TypedExpression<string>;
    readonly amount: TypedExpression<number>;
    readonly bonus: TypedExpression<number | undefined>;
  }): Ranking => ({
    region: row.region,
    second: d.param ? P.tag : row.customer,
    value: d.order === 1 ? row.bonus.orElse(-5) : row.amount,
    tie: d.stage === "select" ? row.id.asc() : View.key.asc(),
  });

function ordersPlans(d: Design) {
  const orders = View.from(Orders, "row");
  const customers = View.from(Customers, "row");
  const positive = orders.where((row) => row.amount.gt(d.param ? P.minimum : d.minimum));
  const eligible = d.requireMemo ? positive.where((row) => row.memo.isPresent()) : positive;

  const on = {
    as: "account",
    on: (o: TypedExpression<Order>, c: TypedExpression<Customer>) => o.customer.eq(c.id),
  } as const;

  const projected = (relation: typeof orders) =>
    relation.select((row) => {
      const fields = {
        id: row.id,
        customer: row.customer,
        region: row.region,
        amount: row.amount,
        memo: row.memo,
        bonus: row.bonus,
      };

      return d.param ? { ...fields, tag: P.tag } : fields;
    });

  const output = (relation: HasRelationInternals) => ({ v: compiled(d, "v", relation) });
  const rank = orderRanking(d);

  const stages: Readonly<Record<Stage, () => { readonly v: RelationPlan }>> = {
    select: () => {
      if (d.top) return output(ranked(d, eligible, rank));

      // A keyed output, as `View.circuit` writes to a State collection: State keys are one string field.
      return {
        v: compilePlan(
          "v",
          {
            kind: "key",
            input: expressionOf(projected(eligible)),
            key: keyExpression(d.stateKeys ? "id" : ["region", "id"]),
          },
          d.param ? PARAMETER_NAMES : [],
        ),
      };
    },
    row: () => {
      const linked = eligible.leftJoin(customers, on).selectRow(linkOrder);

      // The linked row ranks by amount: `order` 1 does not apply to it.
      return output(
        d.top ? ranked(d, linked, (row) => orderRanking({ ...d, order: 0 })(row)) : linked,
      );
    },
    inner: () => {
      const joined = eligible.join(customers, on);

      return output(d.top ? ranked(d, joined, rank) : joined);
    },
    left: () => {
      const joined = eligible.leftJoin(customers, on);

      return output(d.top ? ranked(d, joined, rank) : joined);
    },
    composite: () => {
      const joined = eligible.join(customers, {
        as: "account",
        on: (o, c) =>
          d.param
            ? View.key(o.customer, o.region, P.tag).eq(View.key(c.id, c.region, P.tag))
            : View.key(o.customer, o.region).eq(View.key(c.id, c.region)),
      });

      return output(d.top ? ranked(d, joined, rank) : joined);
    },
    memo: () => {
      // An optional join key: an order without a memo matches no customer.
      const joined = eligible.leftJoin(customers, {
        as: "account",
        on: (o, c) => o.memo.eq(c.label),
      });

      return output(d.top ? ranked(d, joined, rank) : joined);
    },
    // The optional key on the right: an order without a memo is never found from a customer.
    // The typed API takes the optional side first; the planner reads either order.
    // Customer rows have no amount to rank, so the reverse join ignores `top`.
    reverse: () =>
      output(customers.leftJoin(eligible, { as: "order", on: (c, o) => o.memo.eq(c.label) })),
    aggregate: () => output(aggregated(d, eligible)),
    concat: () => {
      const both = projected(eligible).concat(
        projected(orders.where((row) => row.memo.isPresent())),
      );

      return output(d.top ? ranked(d, both, rank) : both);
    },
  };

  return stages[d.stage]();
}

/** Group fields: every group key here is a string. */
type GroupFields = Readonly<Record<string, TypedExpression<string>>>;

type AggregateFields = Readonly<Record<string, TypedAggregateExpression<unknown>>>;

/**
 * An aggregate over an optional operand. The typed API refuses one, but the
 * engine accepts the plan and skips absent operands ("collects all present
 * values"), so the oracle builds the aggregate node itself.
 */
const overPresent = (
  fn: "sum" | "min" | "max" | "list",
  operand: TypedExpression<number | undefined>,
): TypedAggregateExpression<unknown> => ({
  kind: "aggregate",
  function: fn,
  expression: irOf(operand),
});

/**
 * The aggregate row as `top` reads it. A row reference names its field by
 * path alone, so this row builds the same sort and partition terms as the
 * aggregate's own row, whose fields the index-typed group cannot name.
 */
const aggregateRow = selectors<{
  readonly region: string;
  readonly amount: number;
  readonly orders: number;
}>().row;

/** The design's grouped aggregate over `eligible`, ranked by its sum or count when `top` is set. */
function aggregated(d: Design, eligible: Relation<Order>) {
  const grouped = eligible.groupBy((row) => {
    const groups = [
      () => ({ region: row.region }),
      () => ({ region: row.region, memo: row.memo.orElse("∅") }),
      () => ({ customer: row.customer, region: row.region }),
    ] as const;

    const fields: GroupFields = cycle(groups, d.group)();
    const tagged: GroupFields = d.param ? { ...fields, tag: P.tag } : fields;

    return tagged;
  });

  const aggregates = [
    (row: TypedExpression<Order>) => ({
      orders: View.count(),
      amount: View.sum(row.amount),
      lowest: View.min(row.amount),
      highest: View.max(row.amount),
      amounts: View.list(row.amount),
    }),
    (row: TypedExpression<Order>) => ({
      orders: View.count(),
      lowest: View.min(row.amount),
      highest: View.max(row.amount),
      amounts: View.list(row.amount),
    }),
    (row: TypedExpression<Order>) => ({
      amount: overPresent("sum", row.bonus),
      lowest: overPresent("min", row.bonus),
      highest: overPresent("max", row.bonus),
      amounts: overPresent("list", row.bonus),
    }),
  ] as const;

  const summary = grouped.aggregate((row) => {
    const fields: AggregateFields = cycle(aggregates, d.aggs)(row);

    const weighted: AggregateFields = d.param
      ? { ...fields, weighted: View.sum(P.weight), heaviest: View.max(P.weight) }
      : fields;

    return weighted;
  });

  if (!d.top) return summary;

  // An aggregate without a sum ranks by its count.
  const ranking: Ranking = {
    region: aggregateRow.region,
    second: d.param ? P.tag : undefined,
    value: d.aggs === 1 ? aggregateRow.orders : aggregateRow.amount,
    tie: View.key.asc(),
  };

  return ranked(d, summary, () => ranking);
}

function graphPlans(d: Design) {
  const nodes = View.from(Graph, "node");
  const members = View.from(Graph, "member");

  const lineage = d.part
    ? nodes.closure({
        parent: (row) => row.parent,
        part: (row) => (d.param ? P.weight : row.part),
        maxDepth: d.maxDepth,
      })
    : nodes.closure<number>({ parent: (row) => row.parent, maxDepth: d.maxDepth });

  if (!d.nearest) return new Map([["lineage", compiled(d, "lineage", lineage)]]);

  const direct = members.select((row) => ({
    group: row.group,
    ref: row.ref,
    ancestor: row.ref,
    depth: View.literal(0),
  }));

  const inherited = members
    .join(lineage, { as: "lineage", on: (member, row) => member.ref.eq(row.ancestor) })
    .select((row) => ({
      group: row.group,
      ref: row.lineage.node,
      ancestor: row.lineage.ancestor,
      depth: row.lineage.depth,
    }));

  return new Map([
    ["lineage", compiled(d, "lineage", lineage)],
    [
      "nearest",
      compiled(
        d,
        "nearest",
        direct.concat(inherited).top({
          partitionBy: (row) => [row.group, row.ref],
          by: (row) => [row.depth.asc(), View.key.asc()],
          limit: 1,
        }),
      ),
    ],
  ]);
}

/** The keyed change an edit makes, before any key mismatch. */
function keyedChange(d: Design, e: Edit): StateChange {
  if (d.family === "graph" && e.source === 0) {
    const key = String(e.key);

    if (e.remove) return { sourceId: SOURCE.node, kind: "delete", key };

    const row: JsonObject = { id: key, part: e.label, other: e.b };

    // Parent 9 is none and 10 is a node outside the graph.
    if (e.a === 9) return { sourceId: SOURCE.node, kind: "upsert", key, value: row };

    const parent = e.a < 9 ? String(e.a) : "external";

    return { sourceId: SOURCE.node, kind: "upsert", key, value: { ...row, parent } };
  }

  if (d.family === "graph") {
    const group = e.b % 2 === 0 ? "a" : "b";
    const ref = e.a === 10 ? "external" : String(e.key);
    const key = JSON.stringify([group, ref]);

    if (e.remove) return { sourceId: SOURCE.member, kind: "delete", key };

    return { sourceId: SOURCE.member, kind: "upsert", key, value: { id: key, group, ref } };
  }

  if (e.source === 0) {
    const key = `o${e.key}`;

    if (e.remove) return { sourceId: SOURCE.orders, kind: "delete", key };

    const base: JsonObject = {
      id: key,
      customer: `c${e.a % 4}`,
      region: cycle(REGIONS, e.b),
      amount: e.amount,
    };

    const row = e.bonus === 4 ? base : { ...base, bonus: cycle(BONUSES, e.bonus) };
    const value = e.memo === 3 ? row : { ...row, memo: `m/${e.memo}` };

    return { sourceId: SOURCE.orders, kind: "upsert", key, value };
  }

  const key = `c${e.key % 4}`;

  if (e.remove) return { sourceId: SOURCE.customers, kind: "delete", key };

  return {
    sourceId: SOURCE.customers,
    kind: "upsert",
    key,
    value: { id: key, region: cycle(REGIONS, e.b), label: `m/${e.label}` },
  };
}

/** The keyed change an edit makes. A mismatched upsert names another id in its row. */
function change(d: Design, e: Edit): StateChange {
  const keyed = keyedChange(d, e);

  if (!e.mismatch || keyed.kind === "delete") return keyed;

  return { ...keyed, value: { ...keyed.value, id: `${String(keyed.key)}x` } };
}

/** Legal input names only the plan's own sources. */
function resolve(h: History): Plan {
  const plans: Readonly<Record<string, RelationPlan>> =
    h.design.family === "graph" ? Rec.fromEntries(graphPlans(h.design)) : ordersPlans(h.design);

  const own = new Set(
    Arr.flatMap(Rec.values(plans), (plan) =>
      Arr.flatMap(plan.nodes, (node) => (node.kind === "source" ? [node.sourceId] : [])),
    ),
  );

  const units = Arr.filter(
    Arr.map(h.units, (unit) =>
      Arr.filter(
        Arr.map(unit, (e) => change(h.design, e)),
        (c) => own.has(c.sourceId),
      ),
    ),
    Arr.isReadonlyArrayNonEmpty,
  );

  return {
    design: h.design,
    plans,
    parameters: h.design.param ? PARAMETERS : undefined,
    units,
  };
}

// ---------- the model ----------

const id = (view: string, key: RowKey) => `${view}/${encodeRowKey(key)}`;

type OutputRow = readonly [string, string];

const byKey = Ord.mapInput(Ord.String, (row: OutputRow) => row[0]);

/** The fault a unit owes, with every key the fault may name. */
interface Fault {
  readonly reason: string;
  readonly keys: readonly string[];
}

/** The owed result of one unit: its fault or null, the output rows after it, and its emitted changes. */
interface Unit {
  readonly fault: Fault | null;
  readonly rows: readonly OutputRow[];
  readonly emitted: readonly string[];
}

/** The upserts of a unit whose key disagrees with the key field of their row. */
const mismatched = (unit: readonly StateChange[]) =>
  Arr.flatMap(unit, (c) => (c.kind === "upsert" && c.value["id"] !== c.key ? [String(c.key)] : []));

const recomputeInput = (
  plan: Plan,
  relation: RelationPlan,
  sources: FullRecomputeInput["sources"],
) =>
  plan.parameters === undefined
    ? { plan: relation, sources }
    : { plan: relation, sources, parameters: plan.parameters };

/**
 * The owed result of each unit. A unit with a mismatched key owes the fault and
 * changes nothing. Otherwise fold the unit into the source rows (the last
 * change to a key wins, a delete of an absent key does nothing), and recompute
 * every view from scratch. The owed emissions are the keys whose row differs
 * from the rows before the unit.
 */
function model(plan: Plan): Unit[] {
  const state = new Map<string, Map<string, JsonObject>>();
  let previous = new Map<string, string>();
  const owed: Unit[] = [];

  for (const unit of plan.units) {
    const bad = mismatched(unit);

    if (Arr.isReadonlyArrayNonEmpty(bad)) {
      owed.push({
        fault: { reason: "KeyMismatch", keys: Arr.sort(bad, Ord.String) },
        rows: Arr.sort(previous, byKey),
        emitted: [],
      });
      continue;
    }

    for (const c of unit) {
      const rows = state.get(c.sourceId) ?? new Map<string, JsonObject>();
      state.set(c.sourceId, rows);

      if (c.kind === "upsert") rows.set(String(c.key), c.value);
      else rows.delete(String(c.key));
    }

    const sources = Rec.fromEntries(
      Arr.map(Rec.values(SOURCE), (sourceId) => [
        sourceId,
        Arr.map([...(state.get(sourceId) ?? [])], ([key, row]) => ({ key, row })),
      ]),
    );

    const rows = new Map<string, string>();

    for (const [name, relation] of Rec.toEntries(plan.plans)) {
      const result = fullRecompute(recomputeInput(plan, relation, sources), plan.design.stateKeys);

      for (const { key, row } of result.rows) rows.set(id(name, key), canonicalJson(row));
    }

    // A change is an absolute upsert, or a delete of a key that left the output.
    const changed = Arr.filter(
      Arr.dedupe([...previous.keys(), ...rows.keys()]),
      (key) => previous.get(key) !== rows.get(key),
    );

    const emitted = Arr.map(changed, (key) => `${rows.has(key) ? "upsert" : "delete"} ${key}`);
    owed.push({ fault: null, rows: Arr.sort(rows, byKey), emitted: Arr.sort(emitted, Ord.String) });
    previous = rows;
  }

  return owed;
}

// ---------- the driver ----------

/**
 * A clock that never moves. Spans read the clock; a test whose count could follow a clock is not
 * judged for work, and no law here reads time.
 */
const stopped: Clock.Clock = {
  currentTimeMillisUnsafe: () => 0,
  currentTimeMillis: Effect.succeed(0),
  monotonicTimeNanosUnsafe: () => 0n,
  monotonicTimeNanos: Effect.succeed(0n),
  currentTimeNanosUnsafe: () => 0n,
  currentTimeNanos: Effect.succeed(0n),
  sleep: () => Effect.void,
};

const host = CheckpointStore.layer.pipe(
  Layer.provideMerge(MemoryStorage.layer(Streamsy.group(), { readLimit: 200 })),
  Layer.provideMerge(Layer.succeed(Clock.Clock, stopped)),
);

/** What the driver observed of a unit's failure: a typed ViewDataFault, or any other cause in text. */
const ObservedFailure = Schema.Union([
  Schema.Struct({ reason: Schema.String, key: Schema.String }),
  Schema.Struct({ defect: Schema.String }),
]);

const Observed = Schema.Struct({
  failure: Schema.NullOr(ObservedFailure),
  rows: Schema.Array(Schema.Tuple([Schema.String, Schema.String])),
  emitted: Schema.Array(Schema.String),
});

type Observed = typeof Observed.Type;

const defect = <E>(cause: Cause.Cause<E>) => ({ defect: Cause.pretty(cause).slice(0, 400) });

/** A unit's failure as data. A ViewDataFault is a typed failure; the same fault as a defect is not (docs: "defects, not failures"). */
function failure<E>(cause: Cause.Cause<E>): typeof ObservedFailure.Type {
  if (Cause.hasDies(cause)) return defect(cause);

  return Option.match(Option.filter(Cause.findErrorOption(cause), Schema.is(ViewDataFault)), {
    onNone: () => defect(cause),
    onSome: (fault) => ({ reason: fault.reason._tag, key: String(fault.key) }),
  });
}

/** Each unit in its own memory owner transaction; records the unit's failure, the materialized rows and the sorted emitted keys. */
const runUnits = (plan: Plan, observe: (checkpoint: string, value: Observed) => void) =>
  Effect.gen(function* () {
    // `View.circuit` passes true, `View.live` and `View.local` pass false, and the repo's tests omit it: cover the default too.
    const engine = yield* plan.design.stateKeys
      ? makeEngine(plan.plans, true)
      : makeEngine(plan.plans);

    const owner = yield* StorageOwner;
    const rows = new Map<string, string>();

    for (const [index, unit] of plan.units.entries()) {
      const process = Effect.flatMap(currentBackend, (backend) =>
        engine.process(backend, "oracle", unit, plan.parameters),
      );

      const exit = yield* Effect.exit(owner.withTransaction(process));
      const emitted: string[] = [];

      if (Exit.isSuccess(exit))
        for (const c of exit.value) {
          const key = id(c.view, c.key);
          emitted.push(`${c.kind} ${key}`);

          if (c.kind === "delete") rows.delete(key);
          else rows.set(key, canonicalJson(c.value));
        }

      observe(`unit ${index}`, {
        failure: Exit.isFailure(exit) ? failure(exit.cause) : null,
        rows: Arr.sort(rows, byKey),
        emitted: Arr.sort(emitted, Ord.String),
      });
    }
  });

/**
 * Run each unit through `engine.process`. A failed unit emits nothing, and the
 * next unit runs. A failure outside a unit is recorded as `setup`. The memory
 * backend never suspends, so the run is synchronous: no timer, so the work
 * bound judges it.
 */
function driver(
  plan: Plan,
  observe: (checkpoint: string, value: Observed | { readonly defect: string }) => void,
) {
  const exit = Effect.runSyncExit(
    runUnits(plan, observe).pipe(
      // oxlint-disable-next-line effecttsgo/strict-effect-provide -- The driver is the entry point of each history.
      Effect.provide(host),
      Effect.provideService(Clock.Clock, stopped),
    ),
  );

  if (Exit.isFailure(exit)) observe("setup", defect(exit.cause));
}

// ---------- the check ----------

const valueAt = (trace: ReadonlyArray<Observation>, checkpoint: string) =>
  Option.map(
    Arr.findFirst(trace, (o) => o.checkpoint === checkpoint),
    (o) => o.value,
  );

const seen = (trace: ReadonlyArray<Observation>, checkpoint: string) =>
  Option.flatMap(valueAt(trace, checkpoint), Schema.decodeUnknownOption(Observed));

/** A unit that owes a fault must fail with the owed reason and name one of the mismatched keys. */
function checkFault(
  checkpoint: string,
  observed: Observed,
  fault: Fault | null,
): Verdict | undefined {
  if (fault === null)
    return observed.failure === null
      ? undefined
      : violation(checkpoint, JSON.stringify(observed.failure), "valid units commit");

  const named =
    observed.failure !== null && "reason" in observed.failure ? observed.failure : undefined;

  const verdict = differs(checkpoint, "faulted units roll back", named?.reason, fault.reason);

  if (verdict) return verdict;

  if (named === undefined || !Arr.contains(fault.keys, named.key))
    return violation(checkpoint, `the fault names key ${named?.key}`, "faulted units roll back", {
      actual: named?.key,
      expected: fault.keys,
    });

  return undefined;
}

/**
 * Each unit must fail exactly when it owes a fault, with the owed reason and one
 * of the mismatched keys; then `field` must equal the owed value under `law`.
 */
const checkUnits =
  (law: string, field: "rows" | "emitted") =>
  (_plan: Plan, trace: ReadonlyArray<Observation>, owed: Unit[]): Verdict => {
    const setup = valueAt(trace, "setup");

    if (Option.isSome(setup))
      return violation("setup", JSON.stringify(setup.value), "valid units commit");

    for (const [index, unit] of owed.entries()) {
      const checkpoint = `unit ${index}`;
      const observed = seen(trace, checkpoint);

      if (Option.isNone(observed))
        return violation(checkpoint, "the unit was not run", "valid units commit");

      const verdict =
        checkFault(checkpoint, observed.value, unit.fault) ??
        differs(
          checkpoint,
          unit.fault === null ? law : "faulted units roll back",
          observed.value[field],
          unit[field],
        );

      if (verdict) return verdict;
    }

    return pass;
  };

// ---------- reach ----------

const AggregateRow = Schema.fromJsonString(
  Schema.Struct({
    amount: Schema.optionalKey(Schema.Finite),
    lowest: Schema.optionalKey(Schema.Finite),
    highest: Schema.optionalKey(Schema.Finite),
  }),
);

const parseAggregate = Schema.decodeUnknownOption(AggregateRow);

const fractional = (row: string) =>
  Option.exists(
    parseAggregate(row),
    ({ amount: sum }) => sum !== undefined && !Number.isInteger(sum),
  );

const extremesMoved = (before: string, after: string) =>
  Option.exists(
    Option.all([parseAggregate(before), parseAggregate(after)]),
    ([old, next]) => old.lowest !== next.lowest || old.highest !== next.highest,
  );

const unmatched = (key: string) => key.includes("unmatched");

const lineageOf = (rows: ReadonlyMap<string, string>) =>
  canonicalJson(
    Arr.sort(
      Arr.filter([...rows], ([key]) => key.startsWith("lineage/")),
      byKey,
    ),
  );

/** A parent chain that comes back to a node it visited. */
function hasCycle(parents: ReadonlyMap<string, string | undefined>) {
  return Arr.some([...parents.keys()], (start) => {
    const visited = new Set<string>();
    let current: string | undefined = start;

    while (current !== undefined && !visited.has(current)) {
      visited.add(current);
      current = parents.get(current);
    }

    return current !== undefined;
  });
}

/** The committed graph source rows reach a parent cycle after some unit. */
function reachesCycle(plan: Plan, owed: readonly Unit[]) {
  const parents = new Map<string, string | undefined>();

  return Arr.some(Arr.zip(plan.units, owed), ([unit, result]) => {
    if (result.fault !== null) return false;

    for (const c of unit)
      if (c.sourceId !== SOURCE.node) continue;
      else if (c.kind === "delete") parents.delete(String(c.key));
      else {
        const parent = c.value["parent"];
        parents.set(String(c.key), Schema.is(Schema.String)(parent) ? parent : undefined);
      }

    return hasCycle(parents);
  });
}

/** One committed unit after the first: the output rows before and after it. */
interface Step {
  readonly before: ReadonlyMap<string, string>;
  readonly after: ReadonlyMap<string, string>;
  readonly removed: readonly string[];
  readonly added: readonly string[];
}

const stepsOf = (owed: readonly Unit[]): Step[] =>
  Arr.flatMap(Arr.zip(owed, Arr.drop(owed, 1)), ([earlier, unit]): Step[] => {
    if (unit.fault !== null) return [];

    const before = new Map<string, string>(earlier.rows);
    const after = new Map<string, string>(unit.rows);

    return [
      {
        before,
        after,
        removed: Arr.filter([...before.keys()], (key) => !after.has(key)),
        added: Arr.filter([...after.keys()], (key) => !before.has(key)),
      },
    ];
  });

/** Every state comes from the plan and the owed results, never from production. */
function reached(plan: Plan, _trace: ReadonlyArray<Observation>, owed: Unit[]): string[] {
  const states = new Set<string>();
  const d = plan.design;
  const steps = stepsOf(owed);
  const removes = Arr.some(steps, (step) => Arr.isReadonlyArrayNonEmpty(step.removed));

  if (removes) states.add("row removed");

  if (Arr.some(owed, (unit) => unit.fault !== null)) states.add("unit rolled back");

  if (
    Arr.some(
      plan.units,
      (unit) => new Set(Arr.map(unit, (c) => `${c.sourceId}/${String(c.key)}`)).size < unit.length,
    )
  )
    states.add("key edited twice in a unit");

  if (d.family === "orders" && d.stage === "aggregate" && !d.top) {
    if (Arr.some(owed, (unit) => Arr.some(unit.rows, ([, row]) => fractional(row))))
      states.add("fractional sum");

    if (
      Arr.some(steps, ({ before, after }) =>
        Arr.some([...after], ([key, row]) =>
          Option.exists(Option.fromUndefinedOr(before.get(key)), (old) => extremesMoved(old, row)),
        ),
      )
    )
      states.add("aggregate extreme changes");
  }

  const ranks = d.family === "orders" && d.top && d.stage !== "reverse";

  if (
    ranks &&
    Arr.some(
      steps,
      (step) =>
        Arr.isReadonlyArrayNonEmpty(step.removed) && Arr.isReadonlyArrayNonEmpty(step.added),
    )
  )
    states.add("top displacement");

  if (
    ranks &&
    Arr.some(steps, ({ before, after }) =>
      Arr.some([...after], ([key, row]) => before.has(key) && before.get(key) !== row),
    )
  )
    states.add("top row changes in place");

  if (
    d.family === "orders" &&
    Arr.contains(["left", "memo", "row", "reverse"], d.stage) &&
    !ranks &&
    Arr.some(
      steps,
      ({ removed, added }) =>
        (Arr.some(removed, unmatched) && Arr.some(added, (key) => !unmatched(key))) ||
        (Arr.some(added, unmatched) && Arr.some(removed, (key) => !unmatched(key))),
    )
  )
    states.add("left join row rematched");

  if (
    d.family === "orders" &&
    Arr.contains(["inner", "left", "composite"], d.stage) &&
    Arr.some(
      Arr.zip(plan.units, owed),
      ([unit, result]) =>
        Arr.every(unit, (c) => c.sourceId === SOURCE.customers) && result.emitted.length >= 2,
    )
  )
    states.add("right edit fans out");

  if (d.family === "graph") {
    if (Arr.some(steps, ({ before, after }) => lineageOf(before) !== lineageOf(after)))
      states.add("closure reparent");

    if (reachesCycle(plan, owed)) states.add("closure cycle");
  }

  return [...states];
}

// ---------- constructed histories: fixed boundary designs the arbitrary can generate ----------

const base: Design = {
  family: "orders",
  minimum: -2,
  requireMemo: false,
  stage: "select",
  top: false,
  partition: 0,
  descending: false,
  limit: 1,
  group: 0,
  maxDepth: 64,
  part: false,
  nearest: false,
  param: false,
  aggs: 0,
  order: 0,
  stateKeys: false,
};

const order = (key: number, value: number, extra: Partial<Edit> = {}): Edit => ({
  source: 0,
  key,
  remove: false,
  a: 0,
  b: 0,
  amount: value,
  memo: 3,
  label: 0,
  bonus: 4,
  mismatch: false,
  ...extra,
});

const removeOrder = (key: number): Edit => ({ ...order(key, 0), remove: true });

const customer = (key: number, label: number): Edit => ({ ...order(key, 0), source: 1, label });

const removeCustomer = (key: number): Edit => ({ ...customer(key, 0), remove: true });

/** A graph node; parent 9 is none, 10 is "external". */
const node = (key: number, parent: number): Edit => ({ ...order(key, 0), a: parent });

/** A membership of node `key` in group "a". */
const member = (key: number): Edit => ({ ...node(key, 0), source: 1 });

const constructed = [
  {
    name: "a customer's label finds and loses an order memo",
    enters: ["left join row rematched"],
    build: (): History => ({
      design: { ...base, stage: "reverse" },
      units: [[customer(0, 0), order(2, 1)], [order(1, 1, { memo: 0 })], [order(1, 1)]],
    }),
  },
  {
    name: "a parameterized aggregate with a fractional weight",
    enters: ["fractional sum", "row removed"],
    build: (): History => ({
      design: { ...base, stage: "aggregate", param: true, group: 2 },
      units: [
        [order(1, 1), order(2, 2, { a: 1 })],
        [order(3, 0.5)],
        [removeOrder(1), removeOrder(3)],
      ],
    }),
  },
  {
    name: "a parameterized composite join gains and loses a match",
    enters: ["row removed", "right edit fans out"],
    build: (): History => ({
      design: { ...base, stage: "composite", param: true },
      units: [[order(1, 1), order(2, 2)], [customer(0, 0)], [customer(0, 1)], [removeCustomer(0)]],
    }),
  },
  {
    name: "a relinked order through selectRow",
    enters: ["left join row rematched"],
    build: (): History => ({
      design: { ...base, stage: "row" },
      units: [[order(1, 1)], [customer(0, 0)], [customer(0, 2)], [removeCustomer(0)]],
    }),
  },
  {
    name: "a group without a sum empties and refills",
    enters: ["row removed", "aggregate extreme changes"],
    build: (): History => ({
      design: { ...base, stage: "aggregate", aggs: 1 },
      units: [[order(1, 1), order(2, 2)], [removeOrder(2)], [removeOrder(1)], [order(3, 3)]],
    }),
  },
  {
    name: "two pushed filters disagree on a row",
    enters: ["row removed"],
    build: (): History => ({
      design: { ...base, stage: "concat", minimum: 0 },
      units: [
        [order(1, 1), order(2, -1, { memo: 0 })],
        [removeOrder(1), removeOrder(2)],
      ],
    }),
  },
  {
    name: "a group's extremes move while its count and sum stay",
    enters: ["aggregate extreme changes"],
    build: (): History => ({
      design: { ...base, stage: "aggregate" },
      units: [
        [order(1, 1), order(2, 3)],
        [order(1, 2), order(2, 2)],
      ],
    }),
  },
  {
    name: "a group of zeros gains a one",
    enters: ["aggregate extreme changes"],
    build: (): History => ({
      design: { ...base, stage: "aggregate" },
      units: [[order(1, 0)], [order(2, 0)], [order(3, 1)]],
    }),
  },
  {
    name: "a group loses its last bonus",
    enters: ["aggregate extreme changes"],
    build: (): History => ({
      design: { ...base, stage: "aggregate", aggs: 2 },
      units: [[order(1, 1, { bonus: 1 }), order(2, 1)], [order(1, 1)], [order(2, 1, { bonus: 2 })]],
    }),
  },
  {
    name: "tied rows at the limit of a joined top",
    enters: ["top displacement"],
    build: (): History => ({
      design: { ...base, stage: "inner", top: true },
      units: [[customer(0, 0), order(1, 1), order(2, 1)], [order(1, 2)]],
    }),
  },
  {
    name: "a top row changes only its memo",
    enters: ["top row changes in place"],
    build: (): History => ({
      design: { ...base, top: true, descending: true, limit: 2 },
      units: [[order(1, 1), order(2, 2)], [order(2, 2, { memo: 0 })]],
    }),
  },
  {
    name: "a parameterized top over a composite partition",
    enters: ["top displacement"],
    build: (): History => ({
      design: { ...base, stage: "concat", top: true, partition: 2, param: true },
      units: [[order(1, 1)], [order(2, 2)], [order(1, 3, { memo: 1 })]],
    }),
  },
  {
    name: "a State-keyed output loses a row",
    enters: ["row removed"],
    build: (): History => ({
      design: { ...base, stateKeys: true, param: true },
      units: [[order(1, 1)], [removeOrder(1)]],
    }),
  },
  {
    name: "an order's memo finds a customer label",
    enters: ["left join row rematched"],
    build: (): History => ({
      design: { ...base, stage: "memo" },
      units: [[order(1, 1, { memo: 0 }), order(2, 1)], [customer(0, 0)], [customer(0, 1)]],
    }),
  },
  {
    name: "a two-node cycle under a deep maxDepth",
    enters: ["closure cycle", "closure reparent"],
    build: (): History => ({
      design: { ...base, family: "graph", maxDepth: 64, part: true, nearest: true },
      units: [[node(1, 2), node(2, 1), node(3, 1), member(3)], [node(2, 9)]],
    }),
  },
  {
    name: "a three-node cycle under maxDepth 5",
    enters: ["closure cycle", "closure reparent"],
    build: (): History => ({
      design: { ...base, family: "graph", maxDepth: 5, part: true, param: true },
      units: [[node(1, 2), node(2, 3), node(3, 1), node(4, 3)], [node(4, 9)], [node(3, 4)]],
    }),
  },
  {
    name: "a row leaves the output",
    enters: ["row removed"],
    build: (): History => ({ design: base, units: [[order(1, 1)], [removeOrder(1)]] }),
  },
  {
    name: "one unit edits a key twice",
    enters: ["key edited twice in a unit"],
    build: (): History => ({
      design: base,
      units: [[order(1, 1), order(1, 2), removeOrder(2), order(2, 0.5)]],
    }),
  },
  {
    name: "a mismatched key rolls the unit back",
    enters: ["unit rolled back"],
    build: (): History => ({
      design: { ...base, stage: "aggregate" },
      units: [[order(1, 1)], [order(1, 2), order(2, 1, { mismatch: true })], [order(3, 1)]],
    }),
  },
  {
    name: "a group sums decimal fractions, then loses one",
    enters: ["fractional sum", "row removed"],
    build: (): History => ({
      design: { ...base, stage: "aggregate" },
      units: [
        [order(1, 0.1), order(2, 0.2), order(3, 0.3)],
        [removeOrder(2)],
        [removeOrder(1), removeOrder(3)],
      ],
    }),
  },
  {
    name: "an integer sum goes fractional, back, then past 2^53",
    enters: ["fractional sum", "aggregate extreme changes"],
    build: (): History => ({
      design: { ...base, stage: "aggregate" },
      units: [
        [order(1, 1), order(2, 2)],
        [order(3, 0.5)],
        [removeOrder(3)],
        [order(4, 2 ** 53 - 1)],
        [order(5, 1)],
        [removeOrder(4)],
        [order(6, 3)],
      ],
    }),
  },
  {
    name: "the group's extremes leave",
    enters: ["aggregate extreme changes"],
    build: (): History => ({
      design: { ...base, stage: "aggregate", group: 1 },
      units: [
        [order(1, 1), order(2, 2), order(3, -1)],
        [removeOrder(2), removeOrder(3)],
      ],
    }),
  },
  {
    name: "a larger row displaces the top row",
    enters: ["top displacement"],
    build: (): History => ({
      design: { ...base, top: true, descending: true, partition: 1 },
      units: [[order(1, 1)], [order(2, 2)]],
    }),
  },
  {
    name: "the top row drops below the next",
    enters: ["top displacement"],
    build: (): History => ({
      design: { ...base, top: true, descending: true },
      units: [[order(1, 2), order(2, 1)], [order(1, 0.5)]],
    }),
  },
  {
    name: "two rows of a partition move in one unit",
    enters: ["top displacement"],
    build: (): History => ({
      design: { ...base, stage: "inner", top: true, descending: true, partition: 1, limit: 2 },
      units: [
        [customer(0, 0), order(1, 1), order(2, 2), order(3, 3)],
        [order(3, 0), order(1, 5)],
        [removeOrder(1), order(4, 4)],
      ],
    }),
  },
  {
    name: "a subtree moves to the root",
    enters: ["closure reparent"],
    build: (): History => ({
      design: { ...base, family: "graph", maxDepth: 3, part: true, nearest: true },
      units: [[node(1, 9), node(2, 1), node(3, 2), node(4, 3)], [node(2, 9)]],
    }),
  },
  {
    name: "a chain past maxDepth closes into a cycle",
    enters: ["closure reparent", "closure cycle"],
    build: (): History => ({
      design: { ...base, family: "graph", maxDepth: 2, part: true, nearest: true },
      units: [
        [node(0, 9), node(1, 0), node(2, 1), node(3, 2), node(4, 3), member(4)],
        [node(0, 4)],
        [node(2, 2)],
        [removeOrder(1)],
        [node(1, 10)],
      ],
    }),
  },
  {
    name: "a customer edit changes two joined orders",
    enters: ["right edit fans out"],
    build: (): History => ({
      design: { ...base, stage: "inner" },
      units: [[order(1, 1), order(2, 2), customer(0, 0)], [customer(0, 1)]],
    }),
  },
  {
    name: "a left-joined order finds and loses its customer",
    enters: ["left join row rematched", "right edit fans out"],
    build: (): History => ({
      design: { ...base, stage: "left" },
      units: [[order(1, 1), order(2, 2)], [customer(0, 0)], [customer(0, 1)], [removeCustomer(0)]],
    }),
  },
];

const histories = {
  arbitrary: history,
  states: [
    "row removed",
    "unit rolled back",
    "key edited twice in a unit",
    "fractional sum",
    "aggregate extreme changes",
    "top displacement",
    "top row changes in place",
    "left join row rematched",
    "closure reparent",
    "closure cycle",
    "right edit fans out",
  ],
  runs: 40,
  fixedSeeds: [1],
  bases: 1,
  constructed,
};

const limits =
  "Units enter at engine.process on the memory backend: normalize (reset, snapshot), View.circuit bindings, checkpoints and SQL backends are not driven, and no unit runs under maxAffectedKeys. KeyMismatch is the only generated data fault. Plan designs are the generated families in the law block, not every composition. The model reuses the production expression evaluator and key encoding.";

/** The trace with the observation at `checkpoint` changed by `edit`. */
const corruptAt = (
  trace: ReadonlyArray<Observation>,
  checkpoint: string,
  alter: (observed: Observed) => Observed,
): Observation[] =>
  Arr.map(trace, (o) =>
    o.checkpoint === checkpoint
      ? Option.match(Schema.decodeUnknownOption(Observed)(o.value), {
          onNone: () => o,
          onSome: (observed) => ({ ...o, value: alter(observed) }),
        })
      : o,
  );

oracleProperty({
  id: "views.circuit.recompute",
  law: {
    statement:
      "For every legal View plan and every sequence of units of keyed upserts and deletes over its sources, the materialized output after each unit equals fullRecompute of the plan over the source rows after that unit; every valid unit commits, and a unit with a mismatched key fails with KeyMismatch and changes nothing.",
    authority:
      'packages/views/test/sql/view-conformance-suite.ts (`full recompute seed=… unit=…`); site/content/docs/views/index.mdx line 6; ordering-and-limits.mdx fault table (ViewDataFault "Rolls back the unit"); src/sql/engine.ts makeEngine doc ("Input keys must agree with their rows"). Adopted under Gareth\'s request of 2026-12-04 (stream 2026-12-04/in-a-disposable-worktree-of-streamsy-run).',
    limits,
  },
  owns: ["src/sql/engine.ts", "src/sql/operators.ts", "src/sql/runtime.ts"],
  histories,
  resolve,
  model: (plan) => model(plan),
  reached,
  driver,
  check: checkUnits("incremental equals recompute", "rows"),
  timeout: 300_000,
  work: { ratio: 1 },
  calibrations: [
    {
      name: "the unit that removes a row leaves it in place",
      law: "incremental equals recompute",
      history: { constructed: "a row leaves the output" },
      corrupt: (trace) =>
        Option.match(seen(trace, "unit 0"), {
          onNone: () => [...trace],
          onSome: (first) =>
            corruptAt(trace, "unit 1", (observed) => ({ ...observed, rows: first.rows })),
        }),
    },
    {
      name: "the mismatched unit commits",
      law: "valid units commit",
      history: { constructed: "a mismatched key rolls the unit back" },
      corrupt: (trace) =>
        corruptAt(trace, "unit 0", (observed) => ({
          ...observed,
          failure: { reason: "KeyMismatch", key: "o1" },
        })),
    },
  ],
});

oracleProperty({
  id: "views.circuit.emission",
  law: {
    statement:
      "For every legal View plan and every unit over its sources, engine.process returns exactly one change for each output key whose row changed, and none for any other key.",
    authority:
      'site/content/docs/views/ordering-and-limits.mdx line 14 ("Each unit appends at most one change per (collection, key). Unchanged rows emit nothing."); packages/views/test/sql/view-conformance-suite.ts (the emitted-change assertions). Adopted under Gareth\'s request of 2026-12-04.',
    limits,
  },
  owns: ["src/sql/engine.ts", "src/sql/operators.ts", "src/sql/runtime.ts"],
  histories,
  resolve,
  model: (plan) => model(plan),
  reached,
  driver,
  check: checkUnits("changed keys emit once", "emitted"),
  timeout: 300_000,
  work: { ratio: 1 },
  calibrations: [
    {
      name: "a changed key is emitted twice",
      law: "changed keys emit once",
      history: { constructed: "a row leaves the output" },
      corrupt: (trace) =>
        corruptAt(trace, "unit 1", (observed) => ({
          ...observed,
          emitted: [...observed.emitted, ...observed.emitted],
        })),
    },
  ],
});

// ---------- maxAffectedKeys validation ----------

const options = [1, 7, 2 ** 53 - 1, 0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53];

const EngineResult = Schema.Union([
  Schema.Struct({ ok: Schema.Literal(true) }),
  Schema.Struct({ code: Schema.String, path: Schema.String }),
  Schema.Struct({ other: Schema.String }),
]);

/** The one issue of a PlanCheckFailed, or the cause in text. */
function refusal<E>(cause: Cause.Cause<E>): typeof EngineResult.Type {
  const other = { other: Cause.pretty(cause).slice(0, 400) };

  return Option.match(Option.filter(Cause.findErrorOption(cause), Schema.is(PlanCheckFailed)), {
    onNone: () => other,
    onSome: (error) =>
      error.issues.length === 1
        ? Option.match(Arr.head(error.issues), {
            onNone: () => other,
            onSome: (issue) => ({ code: issue.code, path: issue.path }),
          })
        : other,
  });
}

oracleProperty({
  id: "views.circuit.max-affected-keys-option",
  law: {
    statement:
      "For every number n, makeEngine(plans, false, n) succeeds when n is a positive safe integer, and otherwise fails with PlanCheckFailed whose one issue has code invalid-option and path maxAffectedKeys.",
    authority:
      'site/content/docs/views/ordering-and-limits.mdx, Bounding fan-out: "a positive safe integer"; "Non-positive or non-integer values throw PlanCheckFailed (code: \\"invalid-option\\")". Adopted under Gareth\'s request of 2026-12-04.',
    limits: "The listed numbers only. The bound itself, during a unit, is not checked.",
  },
  owns: ["src/sql/engine.ts#makeEngine"],
  histories: { enumerated: options },
  label: (n) => `maxAffectedKeys ${String(n)}`,
  model: (n): typeof EngineResult.Type =>
    Number.isSafeInteger(n) && n > 0
      ? { ok: true }
      : { code: "invalid-option", path: "maxAffectedKeys" },
  driver: (n, observe) => {
    const exit = Effect.runSyncExit(makeEngine(ordersPlans(base), false, n));
    observe("engine", Exit.isSuccess(exit) ? { ok: true } : refusal(exit.cause));
  },
  check: (_n, trace, owed) =>
    differs(
      "engine",
      "maxAffectedKeys must be a positive safe integer",
      Option.getOrUndefined(valueAt(trace, "engine")),
      owed,
    ) ?? pass,
  calibrations: [
    {
      name: "zero is accepted",
      law: "maxAffectedKeys must be a positive safe integer",
      history: { enumerated: 3 },
      corrupt: (trace) =>
        Arr.map(trace, (o) => (o.checkpoint === "engine" ? { ...o, value: { ok: true } } : o)),
    },
  ],
});
