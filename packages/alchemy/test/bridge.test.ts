/* oxlint-disable effecttsgo/async-function, effecttsgo/node-builtin-import, effecttsgo/global-date, effecttsgo/global-timers, effecttsgo/new-promise, eslint/no-underscore-dangle -- This test owns the real local workerd boundary and drives Alchemy's bundler as Alchemy does, through its private plugin options. */
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterAll, beforeAll, expect, test } from "vitest";
import { Miniflare } from "miniflare";
import { Array, Option } from "effect";

/**
 * Shared alarm mode under Alchemy's real Durable Object bridge. The fixture
 * in `support/bridge` is bundled the way `alchemy dev` bundles a Worker: the
 * generated virtual entry, Alchemy's rolldown and its workerd compat plugins.
 */

const here = dirname(new URL(import.meta.url).pathname);

const compatibilityDate = "2026-07-30";

const compatibilityFlags = ["nodejs_compat"];

interface State {
  readonly now: number;
  readonly nativeAlarm: number | null;
  readonly jobs: ReadonlyArray<{ readonly callback: string; readonly attempts: number }>;
  readonly log: ReadonlyArray<{
    readonly kind: string;
    readonly at: number;
    readonly due?: number;
    readonly ok?: boolean;
  }>;
}

const bundle = async (outdir: string) => {
  const alchemy = realpathSync(join(here, "../node_modules/alchemy"));
  const cloudflare = realpathSync(join(here, "../node_modules/@alchemy.run/cloudflare"));
  const fromAlchemy = createRequire(join(alchemy, "package.json"));
  const rolldown = await import(pathToFileURL(fromAlchemy.resolve("rolldown")).href);

  const { esmExternalRequirePlugin } = await import(
    pathToFileURL(fromAlchemy.resolve("rolldown/plugins")).href
  );

  const runtime = realpathSync(join(cloudflare, "../cloudflare-runtime"));

  const compat = (await import(pathToFileURL(join(runtime, "dist/rolldown/plugin.js")).href))
    .default;

  // As Alchemy's Bundle.js does: rebuild the esm-external-require plugin with this rolldown.
  const plugins = compat({ compatibilityDate, compatibilityFlags }).map(
    (plugin: { name?: string; _options?: unknown }) =>
      plugin?.name === "builtin:esm-external-require" && plugin._options
        ? esmExternalRequirePlugin(plugin._options)
        : plugin,
  );

  const build = await rolldown.rolldown({
    input: join(here, "support/bridge/entry.ts"),
    cwd: join(here, ".."),
    external: ["lightningcss", "fsevents"],
    plugins,
    checks: { unresolvedImport: false, ineffectiveDynamicImport: false },
  });

  await build.write({ dir: outdir, format: "esm", codeSplitting: false });
  await build.close();
  // workerd rejects exports that are not handlers, so expose only the two the entry means.
  writeFileSync(join(outdir, "main.js"), 'export { default, Streams } from "./entry.js";\n');
};

let root: string;

let miniflare: Miniflare;

beforeAll(async () => {
  root = mkdtempSync(join(tmpdir(), "streamsy-alchemy-bridge-"));
  await bundle(root);

  miniflare = new Miniflare({
    modules: true,
    scriptPath: join(root, "main.js"),
    modulesRoot: root,
    modulesRules: [{ type: "ESModule", include: ["**/*.js"] }],
    compatibilityDate,
    compatibilityFlags,
    durableObjects: { Streams: { className: "Streams", useSQLite: true } },
  });

  await miniflare.ready;
}, 120_000);

afterAll(async () => {
  await miniflare?.dispose();

  if (root !== undefined) rmSync(root, { recursive: true, force: true });
});

const call = async (name: string, method: string, path: string) => {
  const namespace = await miniflare.getDurableObjectNamespace("Streams");
  const stub = namespace.get(namespace.idFromName(name));

  return stub.fetch(`https://bridge.test${path}`, { method });
};

const state = async (name: string): Promise<State> =>
  // SAFETY: the fixture's /debug/state route returns this shape.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY.
  (await (await call(name, "GET", "/debug/state")).json()) as State;

const waitFor = async (name: string, done: (state: State) => boolean, timeout: number) => {
  const deadline = Date.now() + timeout;

  for (;;) {
    const current = await state(name);

    if (done(current) || Date.now() > deadline) return current;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
};

test("ten passes that report more run back to back, each re-armed with a fresh budget", async () => {
  const started = Date.now();
  expect((await call("burst", "POST", "/debug/burst?n=10")).status).toBe(204);

  const done = await waitFor(
    "burst",
    (current) => Array.filter(current.log, (entry) => entry.kind === "burst").length >= 10,
    10_000,
  );

  const passes = Array.filter(done.log, (entry) => entry.kind === "burst");
  expect(passes).toHaveLength(10);
  // Alchemy's throttle would put the third pass 30 s out. Ten passes inside 5 s show none.
  expect(passes[9]!.at - started).toBeLessThan(5_000);
  expect(Array.every(done.jobs, (job) => job.attempts === 0)).toBe(true);
}, 20_000);

test("a fiber forked inside a pass can arm the alarm after the pass ends", async () => {
  expect((await call("detached", "POST", "/debug/detached?in=200")).status).toBe(204);

  const done = await waitFor(
    "detached",
    (current) => Array.some(current.log, (entry) => entry.kind === "deadline"),
    10_000,
  );

  const reconciled = Array.findFirst(done.log, (entry) => entry.kind === "detached-reconcile");
  expect(Option.map(reconciled, (entry) => entry.ok)).toEqual(Option.some(true));

  // The deadline the detached fiber wrote ran on time, not on a later guard.
  const ran = Array.findFirst(done.log, (entry) => entry.kind === "deadline");
  expect(Option.map(ran, (entry) => entry.at - (entry.due ?? 0) < 2_000)).toEqual(
    Option.some(true),
  );
}, 20_000);
