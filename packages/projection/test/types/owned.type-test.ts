// oxlint-disable effecttsgo/missing-layer-context -- The negative assignments prove that a missing Owned marker is a compile error.
import { Effect, Layer, Schema } from "effect";
import { FetchHttpClient } from "effect/http";
import { Frontier, MemoryStorage, Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { RemoteStreams } from "@streamsy/http";
import { Projection, ProjectionWakeup, type CheckpointStore } from "@streamsy/projection";

class Input extends Streamsy.json<Input>()("OwnedTypes/Input", "owned-types/input", {
  schema: Schema.Finite,
}) {}

class Result extends Streamsy.json<Result>()("OwnedTypes/Result", "owned-types/result", {
  schema: Schema.Finite,
}) {}

class Routed extends Streamsy.json<Routed>()("OwnedTypes/Routed", "owned-types/routed/:g/:day", {
  params: { g: Schema.FiniteFromString, day: Schema.String },
  schema: Schema.Finite,
}) {}

class Wake extends Frontier.stream<Wake>()("OwnedTypes/Wake", "owned-types/wake") {}

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

/** A remote layer for `streams`: the stream services, without `Owned` markers. */
const remote = <const Keys extends ReadonlyArray<Streamsy.Any>>(...streams: Keys) =>
  RemoteStreams.layer(Streamsy.group(...streams), { baseUrl: "http://localhost/streams" }).pipe(
    Layer.provide(FetchHttpClient.layer),
  );

// 1. A named output of a `transaction: true` projection.
const transactional = Projection.emit({
  id: "owned-types-transactional",
  inputs: { input: Input },
  outputs: { result: Result },
  transaction: true,
  emit: ({ item }) => ({ result: [item] }),
});

const transactionalAttach = Projection.attach(transactional);

const transactionalLocal = transactionalAttach.pipe(
  Layer.provide(MemoryStorage.layer(Streamsy.group(Input, Result))),
);

const transactionalRemote = transactionalAttach.pipe(
  Layer.provide(Layer.merge(MemoryStorage.layer(Streamsy.group(Input)), remote(Result))),
);

// Without a transaction the output may be on another owner.
const atLeastOnceRemote = Projection.attach(
  Projection.emit({
    id: "owned-types-at-least-once",
    inputs: { input: Input },
    outputs: { result: Result },
    emit: ({ item }) => ({ result: [item] }),
  }),
).pipe(Layer.provide(Layer.merge(MemoryStorage.layer(Streamsy.group(Input)), remote(Result))));

// 2. A routed output class.
const routed = Projection.process({
  id: "owned-types-routed",
  generation: 1,
  inputs: { input: Input },
  outputs: { routed: Projection.perGeneration(Routed, "g", { routeBy: ["day"] }) },
  transaction: true,
  process: () => Effect.void,
});

const routedLocal = Projection.attach(routed).pipe(
  Layer.provide(MemoryStorage.layer(Streamsy.group(Input, Routed))),
);

const routedRemote = Projection.attach(routed).pipe(
  Layer.provide(Layer.merge(MemoryStorage.layer(Streamsy.group(Input)), remote(Routed))),
);

// 3. A trigger of `ProjectionWakeup.attach`. `Projection.attach` follows it over its wire.
const triggered = Projection.process({
  id: "owned-types-triggered",
  inputs: { input: Input },
  process: () => Effect.void,
});

const wakeupLocal = Layer.effectDiscard(
  ProjectionWakeup.attach(triggered, { triggers: [Wake] }),
).pipe(Layer.provide(MemoryStorage.layer(Streamsy.group(Input, Wake))));

const wakeupRemote = Layer.effectDiscard(
  ProjectionWakeup.attach(triggered, { triggers: [Wake] }),
).pipe(Layer.provide(Layer.merge(MemoryStorage.layer(Streamsy.group(Input)), remote(Wake))));

const processRemote = Projection.attach(triggered, { triggers: [Wake] }).pipe(
  Layer.provide(Layer.merge(MemoryStorage.layer(Streamsy.group(Input)), remote(Wake))),
);

// 4. Streams bound with `Protocol.bindOwned` over one shared local protocol.
const sharedProtocol = MemoryStorage.layerProtocol();

const sharedStorage = Layer.mergeAll(
  sharedProtocol,
  Protocol.bindOwned(sharedProtocol, Streamsy.group(Input, Result)),
  Protocol.bindOwned(sharedProtocol, Streamsy.group(Wake)),
);

const transactionalShared = transactionalAttach.pipe(Layer.provide(sharedStorage));

const wakeupShared = Layer.effectDiscard(
  ProjectionWakeup.attach(triggered, { triggers: [Wake] }),
).pipe(Layer.provide(sharedStorage));

// `Protocol.bind` over the same protocol gives no markers.
const transactionalBound = transactionalAttach.pipe(
  Layer.provide(
    Layer.merge(sharedProtocol, Protocol.bind(sharedProtocol, Streamsy.group(Input, Result))),
  ),
);

export type Checks = [
  // A local host gives every marker.
  Assert<Same<Layer.Services<typeof transactionalLocal>, never>>,
  Assert<Same<Layer.Services<typeof routedLocal>, never>>,
  Assert<Same<Layer.Services<typeof wakeupLocal>, never>>,
  // A remote layer gives the stream service but not its marker.
  Assert<Same<Layer.Services<typeof transactionalRemote>, Streamsy.Owned<Result>>>,
  Assert<Same<Layer.Services<typeof routedRemote>, Streamsy.Owned<Routed>>>,
  Assert<Same<Layer.Services<typeof wakeupRemote>, Streamsy.Owned<Wake>>>,
  // An at-least-once output and a `Projection.attach` trigger need no marker.
  Assert<Same<Layer.Services<typeof atLeastOnceRemote>, CheckpointStore>>,
  Assert<Same<Layer.Services<typeof processRemote>, CheckpointStore>>,
  // `Protocol.bindOwned` gives the markers, `Protocol.bind` does not.
  Assert<Same<Layer.Services<typeof transactionalShared>, never>>,
  Assert<Same<Layer.Services<typeof wakeupShared>, never>>,
  Assert<Same<Layer.Services<typeof transactionalBound>, Streamsy.Owned<Result>>>,
];

export const transactionalOk: Layer.Layer<never, unknown> = transactionalLocal;

// @ts-expect-error a transactional output from a remote layer has no Owned<Result>
export const transactionalFails: Layer.Layer<never, unknown> = transactionalRemote;

export const routedOk: Layer.Layer<never, unknown> = routedLocal;

// @ts-expect-error a routed output from a remote layer has no Owned<Routed>
export const routedFails: Layer.Layer<never, unknown> = routedRemote;

export const wakeupOk: Layer.Layer<never, unknown> = wakeupLocal;

// @ts-expect-error a wakeup trigger from a remote layer has no Owned<Wake>
export const wakeupFails: Layer.Layer<never, unknown> = wakeupRemote;
