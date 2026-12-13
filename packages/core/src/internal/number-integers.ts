import { Effect } from "effect";
import { SqlClient } from "effect/sql";

/**
 * Runs Streamsy's own SQL statements with `SafeIntegers` off. Their row decoders expect
 * integers as numbers, and a caller that sets `SafeIntegers` for its own queries must not
 * change how Streamsy reads its rows. Wrap only Streamsy's statements, never an effect that
 * runs app code, so the app's queries keep its setting.
 */
export const numberIntegers = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.provideService(effect, SqlClient.SafeIntegers, false);
