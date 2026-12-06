import type { Streamsy } from "@streamsy/core";
import { Array, Layer } from "effect";
import { layer as engineLayer, type Engine, type Options as EngineOptions } from "../sync.ts";
import { Status } from "./status.ts";

export interface Registration<Q = never> {
  readonly liveLayer: Layer.Layer<Q, never, Engine>;
}

export interface Options<
  G extends Streamsy.Group,
  Q extends ReadonlyArray<Registration>,
> extends EngineOptions<G> {
  readonly queries: Q;
}

/** The query services that a `queries` list registers. */
export type Provided<Q extends ReadonlyArray<Registration>> = {
  readonly [K in keyof Q]: Q[K] extends Registration<infer S> ? S : never;
}[number];

/**
 * The Effect UI services over an engine that already exists: `Live.Status` and each registered
 * query. Use it to share one engine with headless code, or to build the engine yourself.
 */
export const adapter = <const Q extends ReadonlyArray<Registration>>(options: {
  readonly queries: Q;
}): Layer.Layer<Status | Provided<Q>, never, Engine> => {
  const layers: ReadonlyArray<Layer.Layer<never, never, Engine>> = Array.map(
    options.queries,
    (query) => query.liveLayer,
  );

  const merged = Layer.mergeAll(Status.layer, ...layers);

  // SAFETY: each registration's liveLayer provides its own query service, so the merge provides
  // every service in Provided<Q>. TypeScript cannot resolve the mapped tuple for a generic Q.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The public Layer type names each query service.
  return merged as Layer.Layer<Status | Provided<Q>, never, Engine>;
};

/** Provide under a mounted root to share its Effect UI query cache. */
export const layer = <G extends Streamsy.Group, const Q extends ReadonlyArray<Registration>>(
  options: Options<G, Q>,
): Layer.Layer<Engine | Status | Provided<Q>, never, Streamsy.Services<G>> =>
  adapter(options).pipe(Layer.provideMerge(engineLayer(options)));
