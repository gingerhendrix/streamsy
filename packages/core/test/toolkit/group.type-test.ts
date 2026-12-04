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

const union: Equal<Streamsy.Services<typeof group>, A | B> = true;

const memory = MemoryStorage.layer(group);

const hidden: Equal<
  Extract<Layer.Success<typeof memory>, StreamsReader | StreamsWriter>,
  never
> = true;

void [union, hidden];

const memoryExact: Equal<
  Layer.Success<typeof memory>,
  StorageOwner | A | B | Streamsy.Owned<A> | Streamsy.Owned<B>
> = true;

const memoryRequirements: Equal<Layer.Services<typeof memory>, never> = true;

const memoryErrors: Equal<Layer.Error<typeof memory>, never> = true;

const emptyGroup = MemoryStorage.layer(Streamsy.group());

const emptyExact: Equal<Layer.Success<typeof emptyGroup>, StorageOwner> = true;

void [memoryExact, memoryRequirements, memoryErrors, emptyExact];

// @ts-expect-error Hosts require an explicit group.
MemoryStorage.layer(A);

// @ts-expect-error Declaration metadata is internal.
void A.route;

// @ts-expect-error Declaration construction is internal.
void A.make;
