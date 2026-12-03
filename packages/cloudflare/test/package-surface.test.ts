/* oxlint-disable effecttsgo/async-function -- Bun file/package import boundary. */
import { expect, test } from "vitest";
import { Array, Order, Record } from "effect";
import manifest from "../package.json";
import { entryImports } from "../../../examples/test-support/entry-imports.ts";

const dist = (name: string) => new URL(`../dist/${name}`, import.meta.url).pathname;

test("the package exposes the root and the host entry", () => {
  expect(Array.sort(Record.keys(manifest.exports), Order.String)).toEqual([".", "./host"]);
});

test("the package names no Alchemy package", () => {
  for (const name of ["alchemy", "@alchemy.run/cloudflare"]) {
    expect(Record.keys(manifest.dependencies)).not.toContain(name);
    expect(Record.keys(manifest.devDependencies)).not.toContain(name);
    expect(Record.keys(manifest.peerDependencies)).not.toContain(name);
  }
});

test("the host entry does not load cloudflare:workers", () => {
  expect(entryImports(dist("index.js")).has("cloudflare:workers")).toBe(true);
  expect(entryImports(dist("host.js")).has("cloudflare:workers")).toBe(false);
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
