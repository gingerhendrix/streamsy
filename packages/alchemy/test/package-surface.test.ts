/* oxlint-disable effecttsgo/async-function -- Bun file/package import boundary. */
import { expect, test } from "vitest";
import { Array, Order, Record } from "effect";
import manifest from "../package.json";
import { entryImports } from "../../../examples/test-support/entry-imports.ts";

const dist = (name: string) => new URL(`../dist/${name}`, import.meta.url).pathname;

test("the package exposes only the Cloudflare entry", () => {
  expect(Record.keys(manifest.exports)).toEqual(["./cloudflare"]);
});

test("Alchemy is a required peer at one exact version", () => {
  expect(manifest.peerDependencies.alchemy).toBe("2.0.0-beta.87");
  expect(manifest.peerDependencies["@alchemy.run/cloudflare"]).toBe("2.0.0-beta.87");
  expect(manifest).not.toHaveProperty("peerDependenciesMeta");
});

test("the Cloudflare entry exports only what Alchemy changes", async () => {
  const alchemy = await import("@streamsy/alchemy/cloudflare");
  expect(Array.sort(Record.keys(alchemy), Order.String)).toEqual([
    "objectFetch",
    "objectHandlers",
    "router",
  ]);
});

test("the Cloudflare entry loads outside workerd", () => {
  const imports = entryImports(dist("cloudflare.js"));
  expect(imports.has("cloudflare:workers")).toBe(false);
  expect(imports.has("@streamsy/cloudflare")).toBe(false);
  expect(imports.has("@streamsy/cloudflare/host")).toBe(true);
});

test("shared mode reaches Alchemy only through its callback API", () => {
  const imports = entryImports(dist("cloudflare.js"));
  expect(imports.has("alchemy/Callback")).toBe(true);
  expect(imports.has("alchemy")).toBe(false);
});
