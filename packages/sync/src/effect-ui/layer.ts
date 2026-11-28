import type { Streamsy } from "@streamsy/core";
import { Array, Layer, type Duration } from "effect";
import { layer as engineLayer, type Engine, type Options as EngineOptions } from "../engine.ts";
import { Registry } from "./registry.ts";
import { Status } from "./status.ts";

export interface Registration<Q = never> {
  readonly liveLayer: Layer.Layer<Q, never, Engine | Registry>;
}

export interface Options<
  G extends Streamsy.Group,
  Q extends ReadonlyArray<Registration>,
> extends EngineOptions<G> {
  readonly queries: Q;
  readonly sweep?: Duration.Input;
}

export const adapter = <const Q extends ReadonlyArray<Registration>>(
  queries: Q,
  sweep: Duration.Input = 100,
) => {
  const layers = Array.map(queries, (query: Q[number]): Q[number]["liveLayer"] => query.liveLayer);

  return Layer.mergeAll(Status.layer, ...layers).pipe(Layer.provide(Registry.layer(sweep)));
};

/** Provide under a mounted root to share its Effect UI query cache. */
export const layer = <G extends Streamsy.Group, const Q extends ReadonlyArray<Registration>>(
  options: Options<G, Q>,
) => adapter(options.queries, options.sweep).pipe(Layer.provideMerge(engineLayer(options)));
