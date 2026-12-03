import { describe, expect, it } from "@effect/vitest";
import { Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { Schema } from "effect";
import { PlanCheckFailed, View } from "../src/index.ts";

const Item = Schema.Struct({ id: Schema.String, owner: Schema.String, score: Schema.Finite });

class Source extends Streamsy.state<Source>()("ViewsTest/DeclSource", "decl/source/:tenant", {
  params: { tenant: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Out extends Streamsy.state<Out>()("ViewsTest/DeclOut", "decl/out/:tenant/g/:generation", {
  params: { tenant: Schema.String, generation: Schema.FiniteFromString },
  collections: { item: { schema: Item, key: "id" } },
}) {}

class ByOwner extends Streamsy.state<ByOwner>()(
  "ViewsTest/DeclByOwner",
  "decl/owner/:tenant/:owner/g/:generation",
  {
    params: {
      tenant: Schema.String,
      owner: Schema.String,
      generation: Schema.FiniteFromString,
    },
    collections: { item: { schema: Item, key: "id" } },
  },
) {}

class Owners extends Streamsy.state<Owners>()("ViewsTest/DeclOwners", "decl/owners/:tenant", {
  params: { tenant: Schema.String },
  collections: { owner: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

const items = View.from(Source, "item");

const params = Source.paramCodecs;

/** The issues of the PlanCheckFailed a declaration throws. */
const thrown = (declare: () => void): PlanCheckFailed => {
  try {
    declare();
  } catch (error) {
    if (Schema.is(PlanCheckFailed)(error)) return error;
    throw error;
  }

  throw new Error("Expected the declaration to throw PlanCheckFailed");
};

/** Pass a definition the types reject, to reach the runtime check. */
// oxlint-disable-next-line typescript/no-explicit-any -- The runtime checks guard definitions the types reject.
const circuitUnchecked = (definition: any) => View.circuit(definition);

// oxlint-disable-next-line typescript/no-explicit-any -- The runtime checks guard definitions the types reject.
const circuitOutputsUnchecked = (definition: any) => View.circuitOutputs(definition);

describe("declaration mistakes throw PlanCheckFailed with a message", () => {
  it("missing-parameter", () => {
    expect(
      thrown(() =>
        circuitUnchecked({
          id: "decl",
          output: Projection.perGeneration(Out, "generation"),
          views: { item: items },
        }),
      ).message,
    ).toBe(
      `params.tenant: Missing circuit parameter tenant, which State ${Out.key} needs (missing-parameter)`,
    );
    // @ts-expect-error the view reads a State whose tenant param the local view lacks
    expect(thrown(() => View.local({ id: "decl", views: { item: items } })).message).toBe(
      `params.tenant: Missing circuit parameter tenant, which State ${Source.key} needs (missing-parameter)`,
    );
  });

  it("unwrapped-output", () => {
    expect(
      thrown(() => circuitUnchecked({ id: "decl", params, output: Out, views: { item: items } }))
        .message,
    ).toBe("output: Circuit output output requires Projection.perGeneration (unwrapped-output)");
  });

  it("duplicate-output-state", () => {
    expect(
      thrown(() =>
        View.circuitOutputs({
          id: "decl",
          params,
          outputs: {
            a: Projection.perGeneration(Out, "generation"),
            b: Projection.perGeneration(Out, "generation"),
          },
          views: { a: { item: items }, b: { item: items } },
        }),
      ).message,
    ).toBe(`outputs.b: Duplicate output State class ${Out.key} (duplicate-output-state)`);
  });

  it("missing-output-view", () => {
    expect(
      thrown(() =>
        View.circuit({
          id: "decl",
          params,
          output: Projection.perGeneration(Out, "generation"),
          // @ts-expect-error views needs a view for each output collection
          views: {},
        }),
      ).message,
    ).toBe(`views.item: Missing view for output collection ${Out.key}/item (missing-output-view)`);
    expect(
      thrown(() =>
        circuitOutputsUnchecked({
          id: "decl",
          params,
          outputs: { a: Projection.perGeneration(Out, "generation") },
          views: {},
        }),
      ).message,
    ).toBe("views.a: Missing views for output a (missing-output-view)");
  });

  it("unknown-output-collection", () => {
    expect(
      thrown(() =>
        circuitUnchecked({
          id: "decl",
          params,
          output: Projection.perGeneration(Out, "generation"),
          views: { item: items, extra: items },
        }),
      ).message,
    ).toBe(`views.extra: Unknown output collection ${Out.key}/extra (unknown-output-collection)`);
  });

  it("unknown-output", () => {
    expect(
      thrown(() =>
        circuitOutputsUnchecked({
          id: "decl",
          params,
          outputs: { a: Projection.perGeneration(Out, "generation") },
          views: { a: { item: items }, b: { item: items } },
        }),
      ).message,
    ).toBe("views.b: Unknown circuit output b (unknown-output)");
  });

  it("no-output", () => {
    expect(
      thrown(() => circuitOutputsUnchecked({ id: "decl", params, outputs: {}, views: {} })).message,
    ).toBe("outputs: A circuit needs an output State class (no-output)");
  });

  it("routed-view-mismatch", () => {
    const routed = View.routed(items, { by: (row) => ({ owner: row.owner }) });

    expect(
      thrown(() =>
        circuitUnchecked({
          id: "decl",
          params,
          output: Projection.perGeneration(Out, "generation"),
          views: { item: routed },
        }),
      ).message,
    ).toBe("output.item routing: View.routed requires a routed output (routed-view-mismatch)");
    expect(
      thrown(() =>
        circuitUnchecked({
          id: "decl",
          params,
          output: Projection.perGeneration(ByOwner, "generation", { routeBy: ["owner"] }),
          views: { item: items },
        }),
      ).message,
    ).toBe(
      "output.item routing: Each routed view must supply route expressions for owner (routed-view-mismatch)",
    );
    expect(
      thrown(() =>
        // @ts-expect-error a routed view is not a local view
        View.local({ id: "decl", params, views: { item: routed } }),
      ).message,
    ).toBe("item routing: View.routed requires a routed output (routed-view-mismatch)");
  });

  it("invalid-option", () => {
    expect(
      thrown(() =>
        View.circuit({
          id: "decl",
          params,
          maxAffectedKeys: 0,
          output: Projection.perGeneration(Out, "generation"),
          views: { item: items },
        }),
      ).message,
    ).toBe(
      "maxAffectedKeys: maxAffectedKeys must be a positive safe integer, got 0 (invalid-option)",
    );
    expect(thrown(() => View.fn("", 1, () => 1)).message).toBe(
      'View.fn("", 1): View.fn requires a name and a positive integer version (invalid-option)',
    );
    expect(thrown(() => View.fn("score", 0, () => 1)).message).toBe(
      'View.fn("score", 0): View.fn requires a name and a positive integer version (invalid-option)',
    );
  });

  it("unknown-collection", () => {
    // @ts-expect-error the collection is not declared
    expect(thrown(() => View.from(Source, "missing")).message).toBe(
      `View.from(${Source.key}, "missing"): State ${Source.key} has no collection missing (unknown-collection)`,
    );
  });

  it("non-equality-join", () => {
    const joined = items.join(View.from(Owners, "owner"), {
      as: "other",
      on: (left, right) => left.id.ne(right.id),
    });

    expect(
      thrown(() => View.local({ id: "decl", params, views: { joined } })).issues,
    ).toMatchObject([
      {
        code: "non-equality-join",
        view: "joined",
        operator: "inner-join/0",
        path: "on",
        message: "joins require an equality between left-only and right-only expressions",
      },
    ]);
  });

  it("locates a circuit issue by output, view and operator, as ViewDataFault does", () => {
    const failed = thrown(() =>
      View.circuit({
        id: "decl",
        params,
        output: Projection.perGeneration(Out, "generation"),
        views: { item: items.top({ by: (row) => [row.id.desc()], limit: 1 }) },
      }),
    );

    expect(failed.issues).toEqual([
      {
        code: "unstable-top-order",
        output: "output",
        view: "item",
        operator: "top/0",
        path: "orderBy",
        message:
          "top needs a final term that orders by the row key ascending. Use View.key.asc(), or row.id.asc(): id is the source key, and only where calls sit between the source and top",
      },
    ]);
    expect(failed.message).toBe(
      `output.item top/0 orderBy: ${failed.issues[0]?.message} (unstable-top-order)`,
    );
  });
});
