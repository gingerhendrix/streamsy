import { Effect } from "effect";
import { expect, test } from "vitest";

for (const entry of ["index", "testing"])
  test(`the headless ${entry} entry point has no Effect UI dependency`, () =>
    Effect.gen(function* () {
      const build = yield* Effect.promise(() =>
        Bun.build({
          entrypoints: [new URL(`../src/${entry}.ts`, import.meta.url).pathname],
          external: ["effect", "@streamsy/core", "@streamsy/views", "@effect/ui"],
        }),
      );

      expect(build.success).toBe(true);
      const javascript = yield* Effect.promise(() => build.outputs[0]!.text());
      expect(javascript).not.toContain("@effect/ui");
    }).pipe(Effect.runPromise));
