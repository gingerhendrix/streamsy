import { Effect } from "effect";
import { expect, test } from "vitest";

test("the headless entry point has no Effect UI dependency", () =>
  Effect.gen(function* () {
    const build = yield* Effect.promise(() =>
      Bun.build({
        entrypoints: [new URL("../src/index.ts", import.meta.url).pathname],
        external: ["effect", "@streamsy/core", "@streamsy/views", "@effect/ui"],
      }),
    );

    expect(build.success).toBe(true);
    const javascript = yield* Effect.promise(() => build.outputs[0]!.text());
    expect(javascript).not.toContain("@effect/ui");
  }).pipe(Effect.runPromise));
