import { Context, Layer, Schema } from "effect";
import { MemoryStorage, Streamsy } from "../../src/index.ts";
import { Protocol, type StreamsReader, type StreamsWriter } from "../../src/protocol/index.ts";

class Orders extends Streamsy.json<Orders>()("BindOwnedTypes/Orders", "orders", {
  schema: Schema.String,
}) {}

class Wake extends Streamsy.json<Wake>()("BindOwnedTypes/Wake", "wake", {
  schema: Schema.String,
}) {}

class Extra extends Context.Service<Extra, { readonly n: number }>()("BindOwnedTypes/Extra") {}

type Equal<A, B> =
  // oxlint-disable-next-line typescript/no-unnecessary-type-parameters -- Universal quantification checks equality in both directions, including unions.
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

// A host-supplied protocol with one more service, as `BunStorage.layerProtocol` has its client.
const protocol = Layer.merge(MemoryStorage.layerProtocol(), Layer.succeed(Extra, { n: 1 }));

const orders = Streamsy.group(Orders);

const wakes = Streamsy.group(Wake);

// Several groups over the one protocol value.
const orderStreams = Protocol.bindOwned(protocol, orders);

const wakeStreams = Protocol.bindOwned(protocol, wakes);

const storage = Layer.mergeAll(protocol, orderStreams, wakeStreams);

const ownedOutput: Equal<Layer.Success<typeof orderStreams>, Streamsy.Host<typeof orders>> = true;

const ownedRequirements: Equal<Layer.Services<typeof orderStreams>, never> = true;

const ownedErrors: Equal<Layer.Error<typeof orderStreams>, never> = true;

const storageOutput: Equal<
  Extract<Layer.Success<typeof storage>, Streamsy.Owned<Orders> | Streamsy.Owned<Wake>>,
  Streamsy.Owned<Orders> | Streamsy.Owned<Wake>
> = true;

// `Protocol.bind` still gives no markers.
const bound = Protocol.bind(protocol, orders);

const boundOutput: Equal<Layer.Success<typeof bound>, Orders> = true;

// A bare reader and writer, with no owner in the type.
declare const wires: Layer.Layer<StreamsReader | StreamsWriter>;

// @ts-expect-error no StorageOwner in the protocol's output, so its streams get no markers
const wiresOwned = Protocol.bindOwned(wires, orders);

void [ownedOutput, ownedRequirements, ownedErrors, storageOutput, boundOutput, wiresOwned];
