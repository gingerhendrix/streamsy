/* oxlint-disable effecttsgo/node-builtin-import -- This test owns the local workerd bundle and scratch directory. */
import { BunServices } from "@effect/platform-bun";
import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Config, Effect, FileSystem, Path, Record, Schema } from "effect";
import { Miniflare } from "miniflare";

layer(BunServices.layer, { excludeTestServices: true })((it) => {
  it.effect(
    "every reader of a compacted or trimmed stream converges on Durable Object SQLite",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;

        const scratch = yield* Config.String("STREAMSY_TEST_SCRATCH").pipe(
          Config.withDefault(path.join(import.meta.dirname, "../../../build/projection-tests")),
        );

        yield* fs.makeDirectory(scratch, { recursive: true });

        const root = yield* fs.makeTempDirectoryScoped({
          directory: scratch,
          prefix: "compact-workerd-",
        });

        const built = yield* Effect.promise(() =>
          Bun.build({
            entrypoints: [path.join(import.meta.dirname, "support/compact-worker.ts")],
            outdir: path.join(root, "bundle"),
            target: "browser",
            format: "esm",
            external: ["cloudflare:workers"],
          }),
        );

        expect(built.success).toBe(true);
        const output = built.outputs[0];

        if (output === undefined) throw new Error("No compact workerd bundle");

        const miniflare = yield* Effect.acquireRelease(
          Effect.sync(
            () =>
              new Miniflare({
                rootPath: root,
                modulesRoot: path.join(root, "bundle"),
                scriptPath: output.path,
                modules: true,
                compatibilityDate: "2026-08-06",
                cf: false,
                durableObjects: { COMPACT: { className: "CompactObject", useSQLite: true } },
                durableObjectsPersist: path.join(root, "state"),
              }),
          ),
          (instance) => Effect.promise(() => instance.dispose()),
        );

        const response = yield* Effect.promise(() =>
          miniflare.dispatchFetch("http://compact.test/proof"),
        );

        expect(response.status).toBe(200);

        const stats = yield* Schema.decodeUnknownEffect(
          Schema.Record(Schema.String, Schema.Finite),
        )(yield* Effect.promise(() => response.json()));

        for (const [name, count] of Record.toEntries(stats)) expect(count, name).toBeGreaterThan(0);
        expect(Record.keys(stats)).toContain("compacted");
        expect(Record.keys(stats)).toContain("trims");
      }),
    120_000,
  );
});
