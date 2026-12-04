/**
 * A declaration that binds to a value. A singleton projection, State table or view circuit has
 * `singleton`, its bound value. One with params has `at(params)`. A stream class has
 * `address(params)`, which ignores `params` on a singleton stream.
 */
export type Bindable<P, B> =
  | { readonly singleton: B }
  | { readonly at: (params: P) => B }
  | { readonly address: (params: P) => B };

/**
 * Bind any declaration for `params`: its `singleton` for a singleton, `at(params)` for a
 * declaration with params, and `address(params)` for a stream class. A singleton ignores
 * `params`, as its route reads none. `at` and `address` may throw a `RangeError` whose `cause`
 * is an `InvalidStreamParams`; wrap the call in `resolveParams` for request values.
 */
export const bindDeclaration = <P, B>(declaration: Bindable<P, B>, params: P): B =>
  "singleton" in declaration
    ? declaration.singleton
    : "at" in declaration
      ? declaration.at(params)
      : declaration.address(params);
