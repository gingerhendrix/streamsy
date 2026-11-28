import type { Streamsy } from "@streamsy/core";
import { Layer } from "effect";
import type { Engine } from "../engine.ts";
import { layerMemory as engineLayer } from "../testing-sync.ts";
import { adapter, type Options, type Provided, type Registration } from "./layer.ts";
import type { Status } from "./status.ts";

export * from "./live.ts";

/** Provide Live and the State services on one in-process memory host. */
export const layerMemory = <
  const Keys extends ReadonlyArray<Streamsy.Any>,
  const Q extends ReadonlyArray<Registration>,
>(
  options: Options<Streamsy.Group<Keys>, Q>,
): Layer.Layer<Engine | Status | Provided<Q> | Streamsy.Services<Streamsy.Group<Keys>>> =>
  adapter(options.queries, options.sweep).pipe(Layer.provideMerge(engineLayer(options)));
