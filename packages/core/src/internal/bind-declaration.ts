/**
 * A declaration that binds to a value. A singleton declaration has `singleton`, its bound
 * value. A declaration with params has `at(params)`.
 */
export type Bindable<P, B> = { readonly singleton: B } | { readonly at: (params: P) => B };

/**
 * Bind any declaration for `params`: its `singleton` for a singleton, `at(params)` otherwise.
 * A singleton ignores `params`, as its route reads none. `at` may throw a `RangeError` whose
 * `cause` is an `InvalidStreamParams`; wrap the call in `resolveParams` for request values.
 */
export const bindDeclaration = <P, B>(declaration: Bindable<P, B>, params: P): B =>
  "singleton" in declaration ? declaration.singleton : declaration.at(params);
