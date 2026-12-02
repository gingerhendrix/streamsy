// Runtime copies of the relations that src/type-fixtures.ts declares on a phantom relation.
import { Streamsy } from "@streamsy/core";
import { Schema } from "effect";
import { View } from "../../src/index.ts";

const FixtureRow = Schema.Struct({
  id: Schema.String,
  count: Schema.Finite,
  enabled: Schema.Boolean,
  assigneeId: Schema.optionalKey(Schema.String),
});

class Fixtures extends Streamsy.state<Fixtures>()("PlanHash/Fixtures", "plan-hash/fixtures", {
  collections: { row: { schema: FixtureRow, key: "id" } },
}) {}

const fixtureRelation = View.from(Fixtures, "row");

const projectCount = View.fn("project-count", 1, (count: number) => ({ doubled: count * 2 }));

const lineage = fixtureRelation.closure({
  parent: (row) => row.assigneeId,
  part: (row) => row.count,
  maxDepth: 3,
});

export const typeFixtureViews = {
  filter: fixtureRelation.where((row) => row.enabled.eq(true)),
  doubled: fixtureRelation.selectRow((row) => projectCount(row.count)),
  lineage,
  ranked: fixtureRelation
    .select((row) => ({ node: row.id, depth: row.count }))
    .concat(lineage)
    .top({
      partitionBy: (row) => row.node,
      by: (row) => [row.depth.asc(), View.key.asc()],
      limit: 1,
    }),
  parents: fixtureRelation.closure({ parent: (row) => row.id, maxDepth: 3 }),
  counts: fixtureRelation
    .groupBy((row) => ({ enabled: row.enabled }))
    .aggregate((row) => ({ counts: View.list(row.count) })),
  fallback: fixtureRelation.select((row) => ({
    id: row.id,
    assignee: row.assigneeId.orElse("other"),
    present: row.assigneeId.isPresent(),
  })),
};
