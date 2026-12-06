import { describe, expect, it } from "@effect/vitest";
import { Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { Array, Order, Record, Schema } from "effect";
import { View } from "../src/index.ts";
import { circuitPlanOf, planHashOf, type CircuitPlanHolder } from "../src/circuit.ts";
import { circuitPlanHash } from "../src/plan.ts";
import { circuit as shopCircuit, Shop } from "./circuit/support/shop.ts";
import { routedDeclaration } from "./circuit/support/routed-proof.ts";

const Item = Schema.Struct({ id: Schema.String, owner: Schema.String, score: Schema.Finite });

class Source extends Streamsy.state<Source>()("ViewsTest/PlanSource", "plan/source/:tenant", {
  params: { tenant: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Global extends Streamsy.state<Global>()("ViewsTest/PlanGlobal", "plan/global", {
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Out extends Streamsy.state<Out>()("ViewsTest/PlanOut", "plan/out/:tenant/g/:generation", {
  params: { tenant: Schema.String, generation: Schema.FiniteFromString },
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Scores extends Streamsy.state<Scores>()(
  "ViewsTest/PlanScores",
  "plan/scores/:tenant/:owner/g/:generation",
  {
    params: { tenant: Schema.String, owner: Schema.String, generation: Schema.FiniteFromString },
    collections: { item: { schema: Item, key: "id" } },
  },
) {}

class GlobalOut extends Streamsy.state<GlobalOut>()(
  "ViewsTest/PlanGlobalOut",
  "plan/global-out/g/:generation",
  {
    params: { generation: Schema.FiniteFromString },
    collections: { item: { schema: Item, key: "id" } },
  },
) {}

const items = View.from(Source, "item");

const globalItems = View.from(Global, "item");

const outputs = View.circuitOutputs({
  id: "plan-outputs",
  params: Source.paramCodecs,
  outputs: {
    out: Projection.perGeneration(Out, "generation"),
    scores: Projection.perGeneration(Scores, "generation", { routeBy: ["owner"] }),
  },
  views: {
    out: { item: items.where((row) => row.score.gt(1)) },
    scores: { item: View.routed(items, { by: (row) => ({ owner: row.owner }) }) },
  },
});

const singletonOutputs = View.circuitOutputs({
  id: "plan-outputs-singleton",
  outputs: { all: Projection.perGeneration(GlobalOut, "generation") },
  views: { all: { item: globalItems } },
});

/** The plan of a declaration, which every one of these declarations has. */
const planOf = (value: CircuitPlanHolder) => {
  const plan = circuitPlanOf(value);

  if (plan === undefined) throw new Error("Expected a circuit plan");

  return plan;
};

/** The key a reader in another package reads the plan under. */
const CircuitPlanKey = Symbol.for("@streamsy/views/internal/CircuitPlan");

/** Sorted plan names. */
const names = (record: Readonly<Record<string, unknown>>) =>
  Array.sort(Record.keys(record), Order.String);

describe("circuit plan metadata", () => {
  it("View.circuit with params keeps its plans, targets and sources", () => {
    const declaration = shopCircuit();
    const plan = planOf(declaration);

    expect(names(plan.plans)).toEqual([
      '["output","customerTotals"]',
      '["output","goldOrder"]',
      '["output","lineage"]',
      '["output","topOrder"]',
    ]);
    expect(plan.targets['["output","goldOrder"]']).toEqual({
      route: "output",
      collection: "goldOrder",
      routeBy: undefined,
    });
    expect(names(plan.targets)).toEqual(names(plan.plans));
    expect(Record.values(plan.sources).length).toBeGreaterThan(0);

    for (const source of Record.values(plan.sources)) expect(source.state).toBe(Shop.key);

    expect(
      new Set(Array.map(Record.values(plan.sources), (source) => source.collection)),
    ).toStrictEqual(new Set(["order", "customer"]));
    expect(plan.hash).toBe(planHashOf(declaration));
    expect(circuitPlanHash(plan.plans)).toBe(plan.hash);
    expect(circuitPlanOf(declaration.at({ shop: "a" }))).toBe(plan);
  });

  it("singleton View.circuit keeps the route parameters of a routed output", () => {
    const declaration = routedDeclaration();
    const plan = planOf(declaration);

    expect(plan.targets).toEqual({
      '["output","row"]': { route: "output", collection: "row", routeBy: ["workspace", "date"] },
    });
    expect(Record.values(plan.sources)).toEqual([
      { state: "@streamsy/core/Stream/Views/RoutedFacts", collection: "fact" },
    ]);
    expect(plan.hash).toBe(planHashOf(declaration));
    expect(circuitPlanHash(plan.plans)).toBe(plan.hash);
    expect(circuitPlanOf(declaration.singleton)).toBe(plan);
  });

  it("View.circuitOutputs with params keeps every output", () => {
    const plan = planOf(outputs);

    expect(plan.targets).toEqual({
      '["out","item"]': { route: "out", collection: "item", routeBy: undefined },
      '["scores","item"]': { route: "scores", collection: "item", routeBy: ["owner"] },
    });
    expect(names(plan.plans)).toEqual(['["out","item"]', '["scores","item"]']);
    expect(plan.plans['["scores","item"]']?.routeArity).toBe(1);

    for (const source of Record.values(plan.sources))
      expect(source).toEqual({ state: Source.key, collection: "item" });

    expect(plan.hash).toBe(planHashOf(outputs));
    expect(circuitPlanHash(plan.plans)).toBe(plan.hash);

    const binding = outputs.at({ tenant: "a" });
    expect(circuitPlanOf(binding)).toBe(plan);
    const { cleanup } = binding.writePath;
    expect(
      cleanup === undefined
        ? undefined
        : Object.getOwnPropertyDescriptor(cleanup, CircuitPlanKey)?.value,
    ).toBe(plan);
  });

  it("singleton View.circuitOutputs keeps its plan on the declaration and the binding", () => {
    const plan = planOf(singletonOutputs);

    expect(Record.keys(plan.plans)).toEqual(['["all","item"]']);
    expect(Record.values(plan.sources)).toEqual([{ state: Global.key, collection: "item" }]);
    expect(plan.hash).toBe(planHashOf(singletonOutputs));
    expect(circuitPlanOf(singletonOutputs.singleton)).toBe(plan);
  });

  it("reads under a non-enumerable Symbol.for key, as plain data", () => {
    const declaration = shopCircuit();
    const plan = planOf(declaration);

    expect(Object.getOwnPropertyDescriptor(declaration, CircuitPlanKey)?.value).toBe(plan);
    expect(Object.getOwnPropertyDescriptor(declaration, CircuitPlanKey)?.enumerable).toBe(false);
    // structuredClone rejects functions and keeps no prototype, so equality means plain data.
    expect(structuredClone(plan)).toStrictEqual(plan);
    expect(circuitPlanOf({ id: "other" })).toBeUndefined();
    expect(circuitPlanOf({ writePath: { cleanup: () => undefined } })).toBeUndefined();
  });

  it("gives each declaration its own copy", () => {
    const first = planOf(shopCircuit());
    const second = planOf(shopCircuit());

    expect(second.hash).toBe(first.hash);
    expect(second.plans).not.toBe(first.plans);
    expect(second.plans).toStrictEqual(first.plans);
  });
});
