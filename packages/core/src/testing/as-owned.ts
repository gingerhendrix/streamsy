import type { Layer } from "effect";
import type { OwnedEach } from "../toolkit/streamsy.ts";

/**
 * Types only: give a `Streamsy.Owned` marker for each service of `layer`, as a local storage
 * layer does for its group. Use it in a test that builds stream services by hand over a local
 * storage owner, for example with `Layer.succeed`, and feeds them to a `transaction: true`
 * projection output, a routed output or a `ProjectionWakeup.attach` trigger. For streams
 * bound over a local protocol, use `Protocol.bindOwned`, which checks that the protocol has
 * an owner. `asOwned` accepts any layer. It changes no runtime value: the projection's owner
 * checks still run.
 */
export const asOwned = <A, E, R>(
  layer: Layer.Layer<A, E, R>,
): Layer.Layer<A | OwnedEach<A>, E, R> =>
  // SAFETY: `Owned` has no runtime value, so the same layer satisfies the wider output type.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The marker is phantom; see SAFETY.
  layer as Layer.Layer<A | OwnedEach<A>, E, R>;
