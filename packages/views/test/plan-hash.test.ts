import { describe, expect, it } from "@effect/vitest";
import { Record } from "effect";
import { planHashOf } from "../src/circuit.ts";
import { circuitPlanHash, orderPlanFields } from "../src/plan.ts";
import { compilePlan, expressionOf } from "../src/relation.ts";
import { canonicalJson } from "../src/runtime/key.ts";
import { circuit as shopCircuit } from "./circuit/support/shop.ts";
import { layoutCircuit } from "./circuit/support/layout.ts";
import { routedDeclaration } from "./circuit/support/routed-proof.ts";
import { dayCircuit } from "./plan-hash/streamos-day.ts";
import { typeFixtureViews } from "./plan-hash/type-fixture-views.ts";

// Stored circuits compare these hashes on every unit. A changed hash forces every running
// circuit to a new generation, so a change here must be deliberate and named in the
// release note.
const circuits = {
  shop: shopCircuit(),
  shopChanged: shopCircuit(1, true),
  layout: layoutCircuit,
  routed: routedDeclaration(),
  streamosDay: dayCircuit,
};

const relationPlans = Record.map(typeFixtureViews, (relation, name) =>
  orderPlanFields(compilePlan(name, expressionOf(relation))),
);

describe("plan-hash golden", () => {
  it("keeps every circuit plan hash", () => {
    expect(Record.map(circuits, (declaration) => planHashOf(declaration))).toEqual({
      shop: "d11b556b",
      shopChanged: "5d599c6a",
      // Was 22effe27. The fixture's top now ends with View.key.asc() instead of row.id.asc(),
      // which the 0.18 top rule rejects after a join.
      layout: "af88a2e3",
      routed: "3dda7056",
      streamosDay: "8db42167",
    });
  });

  it("keeps every type fixture plan hash", () => {
    expect(Record.map(relationPlans, (plan, name) => circuitPlanHash({ [name]: plan }))).toEqual({
      counts: "1d3b5286",
      doubled: "2fe2b559",
      fallback: "87d98b8f",
      filter: "55976880",
      lineage: "be2ae25d",
      parents: "5fc65b44",
      ranked: "5602545c",
    });
  });

  it("serializes relation expressions without opaque objects", () => {
    // A facade that leaked into a plan would make canonicalJson throw, or serialize as {}.
    for (const plan of Record.values(relationPlans))
      expect(canonicalJson(plan)).not.toContain("{}");

    for (const relation of Record.values(typeFixtureViews))
      expect(canonicalJson(expressionOf(relation))).not.toContain("{}");
  });
});
