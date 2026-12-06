// oxlint-disable-next-line effecttsgo/node-builtin-import -- A synchronous read of the source tree at collection time.
import { readdirSync, readFileSync } from "node:fs";
import { Array } from "effect";
import { expect, test } from "vitest";

// The adapter builds on the headless public API only, so another UI framework can do the same.
const folder = new URL("../src/effect-ui/", import.meta.url);

/**
 * Relative specifiers that leave `src/effect-ui/`, by file: the headless entry and the error
 * classes. `testing-live.ts` also needs `layerMemory`.
 */
const allowed = (file: string) =>
  file === "testing-live.ts"
    ? ["../sync.ts", "../errors.ts", "../testing-sync.ts"]
    : ["../sync.ts", "../errors.ts"];

const specifiers = (source: string) =>
  Array.map(
    [
      ...source.matchAll(/\bfrom\s+["']([^"']+)["']/g),
      ...source.matchAll(/\bimport\s*\(?\s*["']([^"']+)["']/g),
    ],
    (match) => match[1]!,
  );

const files = Array.filter(readdirSync(folder), (file) => file.endsWith(".ts"));

test("src/effect-ui has files to check", () => {
  expect(files).toContain("mutation.ts");
  expect(specifiers(readFileSync(new URL("mutation.ts", folder), "utf8"))).toContain("../sync.ts");
});

for (const file of files)
  test(`src/effect-ui/${file} imports only the public headless entry and errors from outside its folder`, () => {
    const outside = Array.filter(
      specifiers(readFileSync(new URL(file, folder), "utf8")),
      (specifier) => specifier.startsWith("../"),
    );

    expect(Array.filter(outside, (specifier) => !allowed(file).includes(specifier))).toEqual([]);
  });
