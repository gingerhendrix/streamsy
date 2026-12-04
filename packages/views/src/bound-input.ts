/* oxlint-disable typescript/no-explicit-any -- Existential State classes retain exact param, collection, and service types at the generic boundary. */
import type { DurableState, Streamsy } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";

/**
 * The members of a State input other than its binding: `singleton`, `at(params)`, or the
 * `address(params)` of a stream class. The route's own `address` is left out, because the
 * binding's `address` replaces it.
 */
export type InputCore = Omit<StreamRoute.StreamRoute<any, any>, "address"> &
  Streamsy.Any & {
    readonly collections: DurableState.Collections;
    readonly paramCodecs: StreamRoute.ParamCodecs;
  };

/** The address an input binds to: its `singleton`, or the result of `at` or `address`. */
export type AddressOf<I> = I extends { readonly singleton: infer A }
  ? A
  : I extends { readonly at: (...args: any) => infer A }
    ? A
    : I extends { readonly address: (...args: any) => infer A }
      ? A
      : never;
