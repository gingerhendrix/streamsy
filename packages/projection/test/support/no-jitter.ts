import { Layer, Random } from "effect";

/** A random source that always returns `value`, so a jittered schedule is deterministic. */
export const fixedRandom = (value: number): Random.Random => ({
  nextDoubleUnsafe: () => value,
  nextIntUnsafe: () => 0,
});

/**
 * Jitter scales a delay by `0.8 * (1 - r) + 1.2 * r`, which is exactly 1 at `r = 0.5`. Test hosts
 * provide it, so tests that wait for the default binding backoff see 1 s, 2 s, 4 s and so on.
 */
export const noJitter = Layer.succeed(Random.Random, fixedRandom(0.5));
