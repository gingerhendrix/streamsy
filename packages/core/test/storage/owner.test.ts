import { expect, it } from "@effect/vitest";
import { Context, Effect, Layer, Schema } from "effect";
import { MemoryStorage, StorageOwner, Streamsy } from "../../src/index.ts";
import {
  decorateOwner,
  newOwnerId,
  OwnerBackend,
  OwnerSlot,
  ownerParts,
} from "../../src/internal/index.ts";

const buildOwner = Effect.map(Layer.build(MemoryStorage.layer(Streamsy.group())), (context) =>
  Context.get(context, StorageOwner),
);

it.effect("the per-owner slot memoizes one value for each key on one owner", () =>
  Effect.gen(function* () {
    const owner = yield* buildOwner;
    const other = yield* buildOwner;
    let made = 0;

    const make = () => {
      made += 1;

      return { made };
    };

    const key = new OwnerSlot(make);
    const first = ownerParts(owner).slot(key);
    expect(ownerParts(owner).slot(key)).toBe(first);
    expect(ownerParts(owner).slot(new OwnerSlot(make))).not.toBe(first);
    expect(ownerParts(other).slot(key)).not.toBe(first);
    expect(made).toBe(3);
  }).pipe(Effect.scoped),
);

it.effect("each memory host is its own owner with a memory backend", () =>
  Effect.gen(function* () {
    const owner = yield* buildOwner;
    const other = yield* buildOwner;
    expect(owner.id).not.toBe(other.id);
    expect(OwnerBackend.$is("Memory")(ownerParts(owner).backend)).toBe(true);
    expect(owner.capabilities).toEqual(ownerParts(owner).storage.capabilities);
  }).pipe(Effect.scoped),
);

it.effect("a decorated owner keeps its id, transaction and slots", () =>
  Effect.gen(function* () {
    const owner = yield* buildOwner;
    const decorated = decorateOwner(owner, { storage: { ...ownerParts(owner).storage } });
    const key = new OwnerSlot(() => ({}));
    expect(decorated.id).toBe(owner.id);
    expect(decorated.withTransaction).toBe(owner.withTransaction);
    expect(ownerParts(decorated).slot(key)).toBe(ownerParts(owner).slot(key));
  }).pipe(Effect.scoped),
);

it("an owner that buildStorageOwner did not build has no parts", () => {
  const forged = StorageOwner.of({
    id: newOwnerId("forged"),
    capabilities: { fork: "none", atomicScope: "stream", wake: "poll", expiryIndex: "lazy" },
    withTransaction: (body) => body,
    committed: Effect.die("unused"),
  });

  expect(() => ownerParts(forged)).toThrow(TypeError);
});

class Notes extends Streamsy.json<Notes>()("Notes", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.Struct({ text: Schema.String }),
}) {}

it.effect("streams bound on a host carry the owner id", () =>
  Effect.gen(function* () {
    const context = yield* Layer.build(MemoryStorage.layer(Streamsy.group(Notes)));
    expect(Context.get(context, Notes).owner).toBe(Context.get(context, StorageOwner).id);
  }).pipe(Effect.scoped),
);
