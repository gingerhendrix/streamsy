/** Singleton view circuits and readers: optional `params`, `singleton`, and `at(params)`. */
import { Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { Effect, Schema } from "effect";
import { View } from "../src/index.ts";

const Order = Schema.Struct({ orderId: Schema.String, total: Schema.Finite });

class Orders extends Streamsy.state<Orders>()("SingletonViews/Orders", "orders", {
  collections: { order: { schema: Order, key: "orderId" } },
}) {}

class Totals extends Streamsy.state<Totals>()("SingletonViews/Totals", "totals/g/:generation", {
  params: { generation: Schema.FiniteFromString },
  collections: { order: { schema: Order, key: "orderId" } },
}) {}

class Shop extends Streamsy.state<Shop>()("SingletonViews/Shop", "shop/:shop", {
  params: { shop: Schema.String },
  collections: { order: { schema: Order, key: "orderId" } },
}) {}

class ShopTotals extends Streamsy.state<ShopTotals>()(
  "SingletonViews/ShopTotals",
  "shop-totals/:shop/g/:generation",
  {
    params: { shop: Schema.String, generation: Schema.FiniteFromString },
    collections: { order: { schema: Order, key: "orderId" } },
  },
) {}

const orders = View.from(Orders, "order");

const shopOrders = View.from(Shop, "order");

// ---------- circuits ----------

// `params` omitted.
const totals = View.circuit({
  id: "singleton-totals",
  output: Projection.perGeneration(Totals, "generation"),
  views: { order: orders },
});

// `params: {}` stays legal.
const legacyTotals = View.circuit({
  id: "singleton-totals-legacy",
  params: {},
  output: Projection.perGeneration(Totals, "generation"),
  views: { order: orders },
});

// `singleton` is the bound circuit.
export const bound = [totals.singleton, legacyTotals.singleton] as const;

export const boundInputs = totals.singleton.inputs;

export const runTotals = Projection.run(totals.singleton);

export const attachTotals = Projection.attach(totals);

// @ts-expect-error a circuit without params has no `at`
totals.at({});

// @ts-expect-error a circuit without params has no `resolve`
legacyTotals.resolve({});

const shopTotals = View.circuit({
  id: "shop-totals",
  params: { shop: Schema.String },
  output: Projection.perGeneration(ShopTotals, "generation"),
  views: { order: shopOrders },
});

export const shopBound = shopTotals.at({ shop: "s1" });

export const shopResolved = shopTotals.resolve({ shop: "s1" });

export const attachShop = Projection.attach(shopTotals);

// @ts-expect-error a circuit with params has no `singleton`
export const shopSingleton = shopTotals.singleton;

// ---------- readers ----------

// `params` omitted: `open()` gives the reader Effect.
const live = View.live({ id: "singleton-live", views: { orders } });

export const reader = Effect.scoped(
  Effect.gen(function* () {
    const opened = yield* live.open();

    return yield* opened.snapshot;
  }),
);

const legacyLive = View.live({ id: "singleton-live-legacy", params: {}, views: { orders } });

export const legacyReader = legacyLive.open();

// @ts-expect-error a reader without params has no `at`
live.at({});

// @ts-expect-error a reader without params has no `singleton`
export const liveSingleton = live.singleton;

// @ts-expect-error a reader without params takes no params
export const liveWithParams = live.open({});

const shopLive = View.live({
  id: "shop-live",
  params: { shop: Schema.String },
  views: { shopOrders },
});

export const shopReader = shopLive.open({ shop: "s1" });

// @ts-expect-error a reader with params has no `singleton`
export const shopLiveSingleton = shopLive.singleton;

// @ts-expect-error a reader with params has no `at`
export const shopLiveAt = shopLive.at({ shop: "s1" });

// @ts-expect-error a reader with params needs them
export const shopLiveEmpty = shopLive.open({});

// @ts-expect-error a reader with params needs an argument
export const shopLiveNoArgs = shopLive.open();

View.live({
  id: "shop-live-missing-params",
  // @ts-expect-error a view of an input with params needs the reader params
  views: { shopOrders },
});
