/* oxlint-disable typescript/no-explicit-any -- Existential State classes retain exact param, collection, and service types at the generic boundary. */
import type { DurableState, Streamsy } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";

/** The members of a State input other than its binding: `singleton` or `at(params)`. */
export type InputCore = StreamRoute.StreamRoute<any, any> &
  Streamsy.Any & {
    readonly collections: DurableState.Collections;
    readonly paramCodecs: StreamRoute.ParamCodecs;
  };

/** The address an input binds to: its `singleton`, or the result of its `at(params)`. */
export type AddressOf<I> = I extends { readonly singleton: infer A }
  ? A
  : I extends { readonly at: (...args: any) => infer A }
    ? A
    : never;
