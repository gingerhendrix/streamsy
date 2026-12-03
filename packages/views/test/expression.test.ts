import { describe, expect, it } from "@effect/vitest";
import {
  aggregate,
  field,
  irOf,
  literal,
  parameterReference,
  selectors,
} from "../src/expression.ts";
import { canonicalJson } from "../src/runtime/key.ts";

interface Row {
  readonly id: string;
  readonly count: number;
  readonly active: boolean;
  readonly assigneeId?: string;
}

describe("expression construction", () => {
  const x = selectors<Row>();

  // Compare the inert IR that the facade holds.
  it("builds comparisons and nested boolean expressions", () => {
    expect(irOf(x.row.count.gte(2).and(x.row.active.eq(true)))).toEqual({
      kind: "variadic",
      operator: "and",
      operands: [
        {
          kind: "binary",
          operator: "greater-than-or-equal",
          left: { kind: "reference", scope: "row", path: ["count"] },
          right: { kind: "literal", value: 2 },
        },
        {
          kind: "binary",
          operator: "equal",
          left: { kind: "reference", scope: "row", path: ["active"] },
          right: { kind: "literal", value: true },
        },
      ],
    });
    expect(irOf(x.row.id.in("issue-1", "issue-2"))).toEqual({
      kind: "variadic",
      operator: "in",
      operands: [
        { kind: "reference", scope: "row", path: ["id"] },
        { kind: "literal", value: "issue-1" },
        { kind: "literal", value: "issue-2" },
      ],
    });
  });

  it("keeps optional presence, value and fallback explicit", () => {
    expect(irOf(x.row.assigneeId.isPresent())).toEqual({
      kind: "unary",
      operator: "is-present",
      operand: { kind: "reference", scope: "row", path: ["assigneeId"] },
    });
    expect(irOf(x.row.assigneeId.unwrap().eq("user-1"))).toEqual({
      kind: "binary",
      operator: "equal",
      left: {
        kind: "unary",
        operator: "unwrap",
        operand: { kind: "reference", scope: "row", path: ["assigneeId"] },
      },
      right: { kind: "literal", value: "user-1" },
    });
    expect(irOf(x.row.assigneeId.orElse("unassigned"))).toMatchObject({
      kind: "binary",
      operator: "or-else",
    });
  });

  it("builds parameters, keys, aggregates and ordering as frozen inert data", () => {
    const parameter = parameterReference<string>("projectId");
    const key = x.key(x.row.id, x.row.count);
    expect(irOf(parameter)).toEqual({
      kind: "reference",
      scope: "parameter",
      path: ["projectId"],
    });
    expect(irOf(key)).toEqual({
      kind: "variadic",
      operator: "key",
      operands: [irOf(x.row.id), irOf(x.row.count)],
    });
    expect(aggregate.sum(x.row.count)).toEqual({
      kind: "aggregate",
      function: "sum",
      expression: irOf(x.row.count),
    });
    expect(x.row.id.asc()).toEqual({ expression: irOf(x.row.id), direction: "ascending" });
    expect(Object.isFrozen(key)).toBe(true);
    expect(Object.isFrozen(literal(1))).toBe(true);
  });

  it("keeps object key order out of literal identity while preserving array order", () => {
    const original = canonicalJson(irOf(literal({ a: [1, 2], b: true })));
    expect(canonicalJson(irOf(literal({ b: true, a: [1, 2] })))).toBe(original);
    expect(canonicalJson(irOf(literal({ a: [2, 1], b: true })))).not.toBe(original);
    expect(() => canonicalJson(irOf(literal(NaN)))).toThrow("non-finite");
  });
});

describe("row fields that share an IR property name", () => {
  interface IrNamedRow {
    readonly kind: string;
    readonly path: string;
    readonly scope: number;
    readonly object: { readonly field: string };
    readonly in: number;
  }

  const { row } = selectors<IrNamedRow>();

  it("reads kind, path, scope, object and field as row fields", () => {
    expect(irOf(row.kind)).toEqual({ kind: "reference", scope: "row", path: ["kind"] });
    expect(irOf(row.path.eq("a"))).toEqual({
      kind: "binary",
      operator: "equal",
      left: { kind: "reference", scope: "row", path: ["path"] },
      right: { kind: "literal", value: "a" },
    });
    expect(irOf(row.scope.gte(2))).toMatchObject({
      left: { kind: "reference", scope: "row", path: ["scope"] },
    });
    expect(irOf(row.object.field)).toEqual({
      kind: "reference",
      scope: "row",
      path: ["object", "field"],
    });
  });

  it("keeps the 16 operation names as operations and reads them with View.field", () => {
    expect(row.in).toBeTypeOf("function");
    expect(irOf(field(row, "in").gte(1))).toMatchObject({
      left: { kind: "reference", scope: "row", path: ["in"] },
    });
  });

  it("treats a JSON object operand as a literal even when it has a kind key", () => {
    const { row: tagged } = selectors<{ readonly tag: { readonly kind: string } }>();
    expect(irOf(tagged.tag.eq({ kind: "reference" }))).toMatchObject({
      right: { kind: "literal", value: { kind: "reference" } },
    });
  });

  it("does not copy the IR when a facade is spread", () => {
    expect({ ...row.kind }).toEqual({});
    expect(() => irOf({ ...row.kind })).toThrow(TypeError);
  });
});
