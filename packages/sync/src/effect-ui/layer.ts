import type { Streamsy } from "@streamsy/core";
import { Array, Layer, type Duration } from "effect";
import { layer as engineLayer, type Engine, type Options as EngineOptions } from "../engine.ts";
import { Registry } from "./registry.ts";
import { Status } from "./status.ts";

export interface Registration<Q = never> {
  readonly liveLayer: Layer.Layer<Q, never, Engine | Registry>;
}

export interface Options<G extends Streamsy.Group, Q> extends EngineOptions<G> {
  readonly queries: ReadonlyArray<Registration<Q>>;
  readonly sweep?: Duration.Input;
}

export const adapter = <Q>(queries: ReadonlyArray<Registration<Q>>, sweep: Duration.Input = 100) =>
  Layer.mergeAll(Status.layer, ...Array.map(queries, (query) => query.liveLayer)).pipe(
    Layer.provide(Registry.layer(sweep)),
  );

/** Provide under a mounted root to share its Effect UI query cache. */
export const layer = <G extends Streamsy.Group, Q>(options: Options<G, Q>) =>
  adapter(options.queries, options.sweep).pipe(Layer.provideMerge(engineLayer(options)));
