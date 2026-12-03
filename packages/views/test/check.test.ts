import { describe, expect, it } from "@effect/vitest";
import { Streamsy } from "@streamsy/core";
import { Array as Arr, Schema } from "effect";
import { View, type Relation } from "../src/index.ts";
import { collectPlanIssues, PlanCheckFailed } from "../src/check.ts";
import { compilePlan, expressionOf } from "../src/relation.ts";

const Order = Schema.Struct({
  orderId: Schema.String,
  customerId: Schema.String,
  total: Schema.Finite,
  paid: Schema.Boolean,
  rank: Schema.Finite,
});

const Article = Schema.Struct({ slug: Schema.String, views: Schema.Finite });

class Shop extends Streamsy.state<Shop>()("ViewsTest/CheckShop", "check-shop", {
  collections: {
    order: { schema: Order, key: "orderId" },
    customer: {
      schema: Schema.Struct({ customerId: Schema.String, name: Schema.String }),
      key: "customerId",
    },
    article: { schema: Article, key: "slug" },
  },
}) {}

const orders = View.from(Shop, "order");

const topIssues = <Row>(relation: Relation<Row>) =>
  Arr.map(
    Arr.filter(
      collectPlanIssues(compilePlan("top", expressionOf(relation))),
      (issue) => issue.code === "unstable-top-order",
    ),
    ({ code }) => code,
  );

describe("top final term", () => {
  it("accepts the source key, through any number of filters", () => {
    expect(
      topIssues(orders.top({ by: (o) => [o.total.desc(), o.orderId.asc()], limit: 3 })),
    ).toEqual([]);
    expect(
      topIssues(
        orders
          .where((o) => o.total.gt(1))
          .where((o) => [o.paid.eq(true), o.customerId.eq("ben")])
          .top({ partitionBy: (o) => o.customerId, by: (o) => [o.orderId.asc()], limit: 1 }),
      ),
    ).toEqual([]);
  });

  it("accepts a source key whose name does not end in id", () => {
    const articles = View.from(Shop, "article");
    expect(
      topIssues(articles.top({ by: (a) => [a.views.desc(), a.slug.asc()], limit: 1 })),
    ).toEqual([]);
  });

  it("rejects a field that is not the key, whatever its name", () => {
    expect(topIssues(orders.top({ by: (o) => [o.rank.asc()], limit: 1 }))).toEqual([
      "unstable-top-order",
    ]);
    expect(topIssues(orders.top({ by: (o) => [o.customerId.asc()], limit: 1 }))).toEqual([
      "unstable-top-order",
    ]);
  });

  it("rejects a descending key", () => {
    expect(topIssues(orders.top({ by: (o) => [o.orderId.desc()], limit: 1 }))).toEqual([
      "unstable-top-order",
    ]);
  });

  it("ends the proof at a projection or a join and accepts View.key.asc() there", () => {
    const projected = orders.select((o) => ({ orderId: o.orderId, total: o.total }));

    const joined = orders.join(View.from(Shop, "customer"), {
      as: "customer",
      on: (o, c) => o.customerId.eq(c.customerId),
    });

    expect(topIssues(projected.top({ by: (o) => [o.orderId.asc()], limit: 1 }))).toEqual([
      "unstable-top-order",
    ]);
    expect(topIssues(joined.top({ by: (o) => [o.orderId.asc()], limit: 1 }))).toEqual([
      "unstable-top-order",
    ]);
    expect(topIssues(projected.top({ by: () => [View.key.asc()], limit: 1 }))).toEqual([]);
    expect(
      topIssues(joined.top({ by: (o) => [o.total.desc(), View.key.asc()], limit: 1 })),
    ).toEqual([]);
  });

  it("names View.key.asc() in the message, and the source key when filters alone lead to it", () => {
    const [onSource] = collectPlanIssues(
      compilePlan("top", expressionOf(orders.top({ by: (o) => [o.rank.asc()], limit: 1 }))),
    );

    expect(onSource?.message).toBe(
      "top needs a final term that orders by the row key ascending. Use View.key.asc(), or row.orderId.asc(): orderId is the source key, and only where calls sit between the source and top",
    );

    const [projected] = collectPlanIssues(
      compilePlan(
        "top",
        expressionOf(
          orders
            .select((o) => ({ orderId: o.orderId, rank: o.rank }))
            .top({ by: (o) => [o.rank.asc()], limit: 1 }),
        ),
      ),
    );

    expect(projected?.message).toBe(
      "top needs a final term that orders by the row key ascending. Use View.key.asc()",
    );
  });
});

const declareUnstableTop = () =>
  View.local({
    id: "unstable",
    views: { top: orders.top({ by: (o) => [o.rank.asc()], limit: 1 }) },
  });

describe("PlanCheckFailed", () => {
  it("prints one line for each issue, with the circuit output and view", () => {
    const failed = new PlanCheckFailed({
      issues: [
        {
          code: "unstable-top-order",
          view: "topOrder",
          operator: "top/0",
          path: "orderBy",
          message: "top needs View.key.asc()",
        },
        {
          code: "invalid-top-limit",
          output: "output",
          view: "spend",
          operator: "top/0",
          path: "limit",
          message: "top limit must be a positive integer",
        },
        {
          code: "unwrapped-output",
          path: "output",
          message: "Circuit output output requires Projection.perGeneration",
        },
      ],
    });

    expect(failed.message).toBe(
      "topOrder top/0 orderBy: top needs View.key.asc() (unstable-top-order)\n" +
        "output.spend top/0 limit: top limit must be a positive integer (invalid-top-limit)\n" +
        "output: Circuit output output requires Projection.perGeneration (unwrapped-output)",
    );
    expect(String(failed)).toMatch(/^PlanCheckFailed: topOrder top\/0 orderBy: /);
  });

  it("is the error a declaration throws, with the message", () => {
    expect(declareUnstableTop).toThrow(PlanCheckFailed);
    expect(declareUnstableTop).toThrow(
      /^top top\/0 orderBy: top needs a final term .*View\.key\.asc\(\).*\(unstable-top-order\)$/,
    );
  });
});
