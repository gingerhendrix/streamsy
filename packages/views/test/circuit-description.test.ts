import { describe, expect, it } from "@effect/vitest";
import { Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { Array, Option, Schema } from "effect";
import { View, type CircuitDescription } from "../src/index.ts";
import { planHashOf } from "../src/circuit.ts";
import { Results, circuit as shopCircuit, Shop } from "./circuit/support/shop.ts";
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

class Counter extends Streamsy.json<Counter>()("ViewsTest/PlanCounter", "plan/counter", {
  schema: Schema.Finite,
}) {}

const folded = Projection.fold({
  id: "plan-fold",
  inputs: { counter: Counter },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum, { item }) => sum + item,
});

/** The description of a declaration, which every circuit declaration has. */
const described = (declaration: { readonly id: string }): CircuitDescription =>
  Option.getOrThrowWith(View.describe(declaration), () => new Error("Expected a description"));

const shopSource = (collection: string) =>
  ({ kind: "source", state: Shop.key, collection }) as const;

const operator = (name: string) => ({ kind: "operator", name }) as const;

describe("View.describe", () => {
  it("describes View.circuit with params", () => {
    const declaration = shopCircuit();
    const description = described(declaration);

    expect(description.id).toBe(declaration.id);
    expect(description.generation).toBe(declaration.generation);
    expect(description.params).toEqual(["shop"]);
    expect(description.planHash).toBe(planHashOf(declaration));
    expect(description.sources).toEqual([
      { state: Shop.key, collection: "customer" },
      { state: Shop.key, collection: "order" },
    ]);
    expect(description.outputs).toEqual([{ name: "output", state: Results.key }]);
    expect(Array.map(description.views, ({ output, view }) => [output, view])).toEqual([
      ["output", "customerTotals"],
      ["output", "goldOrder"],
      ["output", "lineage"],
      ["output", "topOrder"],
    ]);
    expect(Array.findFirst(description.views, ({ view }) => view === "goldOrder")).toEqual(
      Option.some({
        output: "output",
        view: "goldOrder",
        operators: [
          {
            name: "inner-join/0",
            kind: "inner-join",
            inputs: [shopSource("order"), shopSource("customer")],
          },
          { name: "filter/1", kind: "filter", inputs: [operator("inner-join/0")] },
          { name: "project/2", kind: "project", inputs: [operator("filter/1")] },
          { name: "key/3", kind: "key", inputs: [operator("project/2")] },
        ],
        result: operator("key/3"),
      }),
    );
  });

  it("describes a routed output of a singleton View.circuit", () => {
    const declaration = routedDeclaration();
    const description = described(declaration);

    expect(description.params).toEqual([]);
    expect(description.sources).toEqual([
      { state: "@streamsy/core/Stream/Views/RoutedFacts", collection: "fact" },
    ]);
    expect(description.outputs).toEqual([
      {
        name: "output",
        state: "@streamsy/core/Stream/Views/RoutedRows",
        routeBy: ["workspace", "date"],
      },
    ]);
    expect(description.views).toEqual([
      {
        output: "output",
        view: "row",
        operators: [
          {
            name: "project/0",
            kind: "project",
            inputs: [
              {
                kind: "source",
                state: "@streamsy/core/Stream/Views/RoutedFacts",
                collection: "fact",
              },
            ],
          },
          { name: "project/1", kind: "project", inputs: [operator("project/0")] },
          { name: "key/2", kind: "key", inputs: [operator("project/1")] },
        ],
        result: operator("key/2"),
      },
    ]);
  });

  it("describes every output of View.circuitOutputs with params", () => {
    const description = described(outputs);

    expect(description.params).toEqual(["tenant"]);
    expect(description.planHash).toBe(planHashOf(outputs));
    expect(description.sources).toEqual([{ state: Source.key, collection: "item" }]);
    expect(description.outputs).toEqual([
      { name: "out", state: Out.key },
      { name: "scores", state: Scores.key, routeBy: ["owner"] },
    ]);
    expect(Array.map(description.views, ({ output, view }) => [output, view])).toEqual([
      ["out", "item"],
      ["scores", "item"],
    ]);
    expect(Array.map(description.views[0]?.operators ?? [], ({ kind }) => kind)).toEqual([
      "filter",
      "key",
    ]);
  });

  it("describes a singleton View.circuitOutputs whose view has no operator of its own", () => {
    const description = described(singletonOutputs);

    expect(description.params).toEqual([]);
    expect(description.sources).toEqual([{ state: Global.key, collection: "item" }]);
    expect(description.outputs).toEqual([{ name: "all", state: GlobalOut.key }]);
    expect(description.views).toEqual([
      {
        output: "all",
        view: "item",
        operators: [
          {
            name: "key/0",
            kind: "key",
            inputs: [{ kind: "source", state: Global.key, collection: "item" }],
          },
        ],
        result: operator("key/0"),
      },
    ]);
  });

  it("gives none for anything that is not a circuit declaration", () => {
    expect(View.describe(folded)).toStrictEqual(Option.none());
    expect(View.describe({ id: "x" })).toStrictEqual(Option.none());
    expect(View.describe(outputs.at({ tenant: "a" }))).toStrictEqual(Option.none());
  });

  it("returns the same frozen object on every call", () => {
    const declaration = shopCircuit();
    const description = described(declaration);

    expect(described(declaration)).toBe(description);
    expect(Object.isFrozen(description)).toBe(true);
    expect(Object.isFrozen(description.views)).toBe(true);
    expect(Object.isFrozen(description.views[0]?.operators[0]?.inputs[0])).toBe(true);
    // Plain data: a JSON round trip keeps every field.
    expect(JSON.parse(JSON.stringify(description))).toStrictEqual(description);
  });

  it("names each operator as faults do, and keeps its inputs before it", () => {
    for (const declaration of [shopCircuit(), routedDeclaration(), outputs, singletonOutputs])
      for (const view of described(declaration).views) {
        const seen = new Set<string>();

        for (const { name, kind, inputs } of view.operators) {
          expect(name).toBe(`${kind === "top-n" ? "top" : kind}/${name.split("/")[1]}`);
          expect(name).toMatch(/^[a-z-]+\/\d+$/);

          for (const input of inputs)
            if (input.kind === "operator") expect(seen).toContain(input.name);

          seen.add(name);
        }
      }
  });
});
