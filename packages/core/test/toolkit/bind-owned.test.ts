import { expect, it } from "@effect/vitest";
import { Context, Effect, Layer, Schema } from "effect";
import { MemoryStorage, StorageOwner, Streamsy } from "../../src/index.ts";
import { Protocol } from "../../src/protocol/index.ts";

class Orders extends Streamsy.json<Orders>()("BindOwned/Orders", "orders/:id", {
  params: { id: Schema.String },
  schema: Schema.String,
}) {}

class Wake extends Streamsy.json<Wake>()("BindOwned/Wake", "wake", {
  schema: Schema.String,
}) {}

it.effect("streams bound with bindOwned carry the protocol's owner id", () =>
  Effect.gen(function* () {
    const protocol = MemoryStorage.layerProtocol();

    const context = yield* Layer.build(
      Layer.mergeAll(
        protocol,
        Protocol.bindOwned(protocol, Streamsy.group(Orders)),
        Protocol.bindOwned(protocol, Streamsy.group(Wake)),
      ),
    );

    const owner = Context.get(context, StorageOwner).id;
    expect(Context.get(context, Orders).owner).toBe(owner);
    expect(Context.get(context, Wake).owner).toBe(owner);
  }).pipe(Effect.scoped),
);
