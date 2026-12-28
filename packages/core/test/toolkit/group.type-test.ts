import { Layer, Schema } from "effect";
import { MemoryStorage, type StorageOwner, Streamsy } from "../../src/index.ts";
import { StreamsReader, StreamsWriter } from "../../src/protocol/index.ts";

class A extends Streamsy.json<A>()("GroupTypes/A", "a", {
  schema: Schema.String,
}) {}

class B extends Streamsy.bytes<B>()("GroupTypes/B", "b", {}) {}

const group = Streamsy.group(A, B);

type Equal<A, B> =
  // oxlint-disable-next-line typescript/no-unnecessary-type-parameters -- Universal quantification checks equality in both directions, including unions.
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

export const union: Equal<Streamsy.Services<typeof group>, A | B> = true;

const memory = MemoryStorage.layer(group);

export const hidden: Equal<
  Extract<Layer.Success<typeof memory>, StreamsReader | StreamsWriter>,
  never
> = true;

export const memoryExact: Equal<
  Layer.Success<typeof memory>,
  StorageOwner | A | B | Streamsy.Owned<A> | Streamsy.Owned<B>
> = true;

export const memoryRequirements: Equal<Layer.Services<typeof memory>, never> = true;

export const memoryErrors: Equal<Layer.Error<typeof memory>, never> = true;

const emptyGroup = MemoryStorage.layer(Streamsy.group());

export const emptyExact: Equal<Layer.Success<typeof emptyGroup>, StorageOwner> = true;

// @ts-expect-error Hosts require an explicit group.
MemoryStorage.layer(A);

// @ts-expect-error Declaration metadata is internal.
export const internalRoute = A.route;

// @ts-expect-error Declaration construction is internal.
export const internalMake = A.make;
