import { key, list, type Relation } from "./view.ts";
import {
  field,
  fn,
  selectors,
  type TypedAggregateExpression,
  type TypedExpression,
} from "./expression.ts";

interface FixtureRow {
  readonly id: string;
  readonly count: number;
  readonly enabled: boolean;
  readonly assigneeId?: string;
}

const x = selectors<FixtureRow>();

const booleanExpression: TypedExpression<boolean> = x.row.enabled.eq(true);

const optionalValue: TypedExpression<string> = x.row.assigneeId.unwrap();

void booleanExpression;

void optionalValue;

// @ts-expect-error unknown row fields must fail declaration typechecking
void x.row.missing;

// @ts-expect-error incompatible comparisons must not be lifted
x.row.count.eq("one");

// @ts-expect-error required fields do not expose optional-value unwrapping
void x.row.id.unwrap();

// @ts-expect-error optional values must be unwrapped or defaulted before ordering
x.row.assigneeId.asc();

declare const fixtureRelation: Relation<FixtureRow>;

// @ts-expect-error filters require boolean expressions
fixtureRelation.where((row) => row.count);

fixtureRelation.where((row) => [row.enabled.eq(true), row.count.gte(1)]);

// @ts-expect-error a predicate list must not be empty
fixtureRelation.where(() => []);

// @ts-expect-error every listed predicate must be boolean
fixtureRelation.where((row) => [row.enabled.eq(true), row.count]);

const counts: TypedAggregateExpression<readonly number[]> = list(x.row.count);

void counts;

// @ts-expect-error list requires a string or number expression
list(x.row.enabled);

const projectCount = fn("project-count", 1, (count: number) => ({ doubled: count * 2 }));

const doubled: Relation<{ doubled: number }> = fixtureRelation.selectRow((row) =>
  projectCount(row.count),
);

void doubled;

const lineage: Relation<{
  readonly node: string;
  readonly ancestor: string;
  readonly depth: number;
  readonly path?: readonly number[];
}> = fixtureRelation.closure({
  parent: (row) => row.assigneeId,
  part: (row) => row.count,
  maxDepth: 3,
});

fixtureRelation
  .select((row) => ({ node: row.id, depth: row.count }))
  .concat(lineage)
  .top({ partitionBy: (row) => row.node, by: (row) => [row.depth.asc(), key.asc()], limit: 1 });

fixtureRelation.closure({ parent: (row) => row.id, maxDepth: 3 });

// @ts-expect-error numeric parent fields must be converted to wire keys
fixtureRelation.closure({ parent: (row) => row.count, maxDepth: 3 });

// @ts-expect-error closure requires an explicit depth bound
fixtureRelation.closure({ parent: (row) => row.assigneeId });

// @ts-expect-error a row projection must return a JSON object
fixtureRelation.selectRow((row) => row.id);

const optionalRow = fn("optional-row", 1, (count: number) => (count ? { count } : undefined));

// @ts-expect-error potentially absent objects require a fallback or unwrap
fixtureRelation.selectRow((row) => optionalRow(row.count));

const nested = selectors<{ readonly alias?: { readonly value: { readonly label?: string } } }>();

const requiredLabel = fn("required-label", 1, (label: string) => label.toUpperCase());

const optionalLabel = fn("optional-label", 1, (label: string | undefined) => label ?? "missing");

const optionalField = nested.row.alias.value.label;

optionalLabel(optionalField);

optionalLabel(optionalField.orElse("other"));

requiredLabel(optionalField.unwrap());

// @ts-expect-error a potentially missing argument requires an explicit fallback or optional callback argument
requiredLabel(optionalField);

// @ts-expect-error promises are outside the synchronous expression contract
fn("async-label", 1, (label: string) => Promise.resolve(label));

interface IrNamedRow {
  readonly id: string;
  readonly kind: string;
  readonly path: string;
  readonly scope: number;
  readonly in: number;
}

declare const irNamedRelation: Relation<IrNamedRow>;

// Row fields named like IR properties read the field and keep their row type.
const irNamedSelect: Relation<{
  readonly id: string;
  readonly kind: string;
  readonly path: string;
}> = irNamedRelation.select((row) => ({ id: row.id, kind: row.kind, path: row.path }));

void irNamedSelect;

irNamedRelation.where((row) => row.kind.eq("web").and(row.scope.gte(2)));

irNamedRelation.where((row) => field(row, "in").gte(1));

// @ts-expect-error `in` is the operation, so a row field named `in` needs View.field
irNamedRelation.where((row) => row.in.gte(1));

// @ts-expect-error a JSON value is not an expression
irNamedRelation.select(() => ({ kind: "web" }));

interface FixtureOwner {
  readonly id: string;
  readonly name: string;
}

declare const owners: Relation<FixtureOwner>;

fixtureRelation.join(owners, { as: "owner", on: (row, owner) => row.id.eq(owner.id) });

// @ts-expect-error a join alias that names a left field would replace the field
fixtureRelation.join(owners, { as: "count", on: (row, owner) => row.id.eq(owner.id) });

// @ts-expect-error a left join alias that names a left field would replace the field
fixtureRelation.leftJoin(owners, { as: "assigneeId", on: (row, owner) => row.id.eq(owner.id) });
