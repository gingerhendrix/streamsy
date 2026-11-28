import type { Streamsy } from "@streamsy/core";
import { Layer } from "effect";
import { adapter, type Options, type Registration } from "./effect-ui/layer.ts";
import { layerMemory as engineLayer } from "./testing-sync.ts";

export * from "./effect-ui/live.ts";

/** Provide Live and the State services on one in-process memory host. */
export const layerMemory = <
  const Keys extends ReadonlyArray<Streamsy.Any>,
  const Q extends ReadonlyArray<Registration>,
>(
  options: Options<Streamsy.Group<Keys>, Q>,
) => adapter(options.queries, options.sweep).pipe(Layer.provideMerge(engineLayer(options)));
