/* oxlint-disable effecttsgo/async-function -- Bun file/package import boundary. */
import { expect, test } from "vitest";
import { Array, Order, Record } from "effect";
import manifest from "../package.json";
import { entryImports } from "../../../examples/test-support/entry-imports.ts";

const dist = (name: string) => new URL(`../dist/${name}`, import.meta.url).pathname;

test("the package exposes the root, the host and the portable entry", () => {
  expect(Array.sort(Record.keys(manifest.exports), Order.String)).toEqual([
    ".",
    "./host",
    "./portable",
  ]);
});

test("the package names no Alchemy package", () => {
  for (const name of ["alchemy", "@alchemy.run/cloudflare"]) {
    expect(Record.keys(manifest.dependencies)).not.toContain(name);
    expect(Record.keys(manifest.devDependencies)).not.toContain(name);
    expect(Record.keys(manifest.peerDependencies)).not.toContain(name);
  }
});

test("the host and portable entries do not load cloudflare:workers", () => {
  expect(entryImports(dist("index.js")).has("cloudflare:workers")).toBe(true);
  expect(entryImports(dist("host.js")).has("cloudflare:workers")).toBe(false);
  expect(entryImports(dist("portable.js")).has("cloudflare:workers")).toBe(false);
});

test("the portable entry loads in Bun and exports every root value except StreamsyObject", async () => {
  // Bun cannot resolve `cloudflare:workers`, so this import fails if the entry reaches it.
  const portable = await import("@streamsy/cloudflare/portable");
  expect(Array.sort(Record.keys(portable), Order.String)).toEqual([
    "AlarmSlot",
    "ObjectLink",
    "ObjectStreams",
    "Placement",
    "Wakeup",
    "Wakeups",
    "router",
  ]);
});

test("rule is Placement.rule, not a bare export", async () => {
  const portable = await import("@streamsy/cloudflare/portable");
  expect(Record.keys(portable.Placement)).toContain("rule");
});

test("the root re-exports every portable value", async () => {
  const portable = await import("@streamsy/cloudflare/portable");

  // Bun cannot load the root, so read its export names from the built file.
  const built = await Bun.file(dist("index.js")).text();
  const root = new Bun.Transpiler({ loader: "js" }).scan(built).exports;

  expect(Array.sort(root, Order.String)).toEqual(
    Array.sort([...Record.keys(portable), "StreamsyObject"], Order.String),
  );
});

test("the host entry exposes the shared object runtime", async () => {
  const host = await import("@streamsy/cloudflare/host");
  expect(Array.sort(Record.keys(host), Order.String)).toEqual([
    "AlarmSlot",
    "Placement",
    "acquireObject",
    "isReserved",
    "objectTransportError",
    "providedApp",
    "resolvePlacement",
    "unavailable",
    "withLinks",
  ]);
});
