import { Array, Order, Record } from "effect";
import { spawnSync } from "node:child_process";
import { existsSync, readdirSync } from "node:fs";
import { join } from "node:path";

// Shows whether a project that emits declarations can export what Streamsy
// returns, for example a projection declaration. It runs
// `tsc --noEmit --declaration` in each example and reports every TS2883,
// TS4023, TS4020 and TS4058 error that names a type from a @streamsy package.
// Run it by hand. CI does not run it. Run `bun run build` first, because the
// examples typecheck against the built packages.
//
//   bun run check:declarations
//
// What a failure means. TypeScript must write an import path and an exported
// name for each type that it prints in a declaration file. A failure lists
// Streamsy types that have neither: a type exported only inside a namespace
// (`StreamAddress.StreamAddress`) or a type with no export (`Executable`). A
// consumer that emits declarations (`declaration: true` or `composite: true`)
// and exports such a value gets the same error, and often cannot write the
// annotation by hand. TypeScript reports only the first unnameable type of
// each declaration, so the list is a lower bound: export the names it shows,
// build, and run it again. See roadmap item API-12.
//
// The check is expected to fail until the API-12 names are exported. It exits
// 1 when an example has such an error, and 2 when tsc reports any other error,
// because then the run did not check what it should.
const repoRoot = join(import.meta.dirname, "..");

const examplesDir = join(repoRoot, "examples");

const tsc = join(repoRoot, "node_modules", ".bin", "tsc");

// TS2742 is the TypeScript 5 code for TS2883.
const declarationCodes = new Set(["TS2742", "TS2883", "TS4020", "TS4023", "TS4058"]);

const diagnostic = /^(.+?)\(\d+,\d+\): error (TS\d+): (.*)$/;

// TS2883 says "reference to 'T' from 'path'", TS4023 and TS4058 say "using
// name 'T' from external module "path"", and TS4020 says "using private name
// 'T'" with no module.
const namedType =
  /(?:reference to|using name|using private name) '([^']+)'(?: from (?:external module )?['"]([^'"]+)['"])?/;

const streamsyModule = /@streamsy\/([a-z-]+)|\/packages\/([a-z-]+)\/dist\//;

interface Finding {
  readonly example: string;
  readonly line: string;
  readonly name: string;
}

if (!existsSync(join(repoRoot, "packages", "core", "dist")))
  throw new Error("packages/core/dist is missing. Run `bun run build` first.");

const examples = Array.sort(
  Array.filter(
    Array.map(readdirSync(examplesDir, { withFileTypes: true }), (entry) => entry.name),
    (name) => existsSync(join(examplesDir, name, "tsconfig.json")),
  ),
  Order.String,
);

// Declaration errors that name a @streamsy type, or a type whose module
// TypeScript does not print (TS4020). These make the check fail.
const findings: Finding[] = [];

// Declaration errors that name a third-party type, such as StandardSchemaV1.
// A consumer fixes those by adding the dependency, so they do not fail the check.
const thirdParty: Finding[] = [];

const otherErrors: string[] = [];

const classify = (example: string, line: string) => {
  const match = diagnostic.exec(line);
  const named = namedType.exec(line);

  if (match === null || named === null || !declarationCodes.has(match[2] ?? "")) {
    otherErrors.push(`examples/${example}/${line}`);

    return;
  }

  const module = named[2];

  if (module === undefined) {
    findings.push({ example, line, name: `(module not named) ${named[1] ?? ""}` });

    return;
  }

  const streamsy = streamsyModule.exec(module);

  if (streamsy === null) thirdParty.push({ example, line, name: `${module} ${named[1] ?? ""}` });
  else
    findings.push({
      example,
      line,
      name: `@streamsy/${streamsy[1] ?? streamsy[2] ?? ""} ${named[1] ?? ""}`,
    });
};

for (const example of examples) {
  const result = spawnSync(tsc, ["--noEmit", "--declaration", "-p", "tsconfig.json"], {
    cwd: join(examplesDir, example),
    encoding: "utf8",
  });

  if (result.error !== undefined) throw result.error;

  for (const line of `${result.stdout}${result.stderr}`.split("\n"))
    if (diagnostic.test(line)) classify(example, line);

  const count = Array.length(Array.filter(findings, (finding) => finding.example === example));

  console.log(`examples/${example}: ${String(count)}`);
}

const countByName = (list: ReadonlyArray<Finding>) =>
  Record.map(
    Array.groupBy(list, (finding) => finding.name),
    (group) => Array.length(group),
  );

const report = (title: string, list: ReadonlyArray<Finding>) => {
  const counts = countByName(list);
  console.log(
    `\n${title}: ${String(Array.length(list))} errors, ${String(Array.length(Record.keys(counts)))} types`,
  );

  for (const name of Array.sort(Record.keys(counts), Order.String))
    console.log(`  ${name}: ${String(counts[name] ?? 0)}`);

  if (process.argv.includes("--verbose"))
    for (const finding of list) console.log(`  examples/${finding.example}/${finding.line}`);
};

report("Streamsy types that declaration output cannot name", findings);

if (Array.isArrayNonEmpty(thirdParty)) report("Third-party types (not a failure)", thirdParty);

if (Array.isArrayNonEmpty(otherErrors)) {
  console.error(
    `\ntsc reported ${String(Array.length(otherErrors))} other errors, so this run is not a valid check:`,
  );
  console.error(Array.join(otherErrors, "\n"));
  process.exit(2);
}

if (Array.isArrayNonEmpty(findings)) {
  console.error(
    `\nFAIL: a project that emits declarations cannot export these values. Pass --verbose for each error.`,
  );
  process.exit(1);
}

console.log("\nPASS: every example can emit declarations.");
