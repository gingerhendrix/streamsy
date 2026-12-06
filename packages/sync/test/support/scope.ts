import { Effect, Exit, Scope } from "effect";

/**
 * Run `acquire` in a scope of its own and return the value with the effect that closes the scope,
 * for a test that releases an entry at a chosen point.
 */
export const inScope = Effect.fnUntraced(function* <A, E, R>(acquire: Effect.Effect<A, E, R>) {
  const scope = yield* Scope.make();
  const value = yield* acquire.pipe(Scope.provide(scope));

  return [value, Scope.close(scope, Exit.void)] as const;
});
