import { Array, Record, Schema } from "effect";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

// Packs @streamsy/sync and its workspace dependencies, installs the tarballs
// with npm into an empty project that has only `effect` beside them, and
// imports every entry point. `effect/ui` ships inside `effect`, so the Effect
// UI adapter needs no other package. Run `bun run build` first. Pass a
// directory to keep the project, otherwise it uses a temp dir.
//
//   bun scripts/check-sync-install.ts [work-dir]
const repoRoot = join(import.meta.dirname, "..");

// @streamsy/sync and its @streamsy dependencies, transitively. They install
// together, so each resolves to its local tarball, not the npm release.
const packageDirs = ["core", "projection", "views", "sync"];

const Manifest = Schema.Struct({
  name: Schema.String,
  version: Schema.String,
  dependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  devDependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  peerDependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  optionalDependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
});

const readManifest = (path: string) =>
  Schema.decodeSync(Schema.fromJsonString(Manifest))(readFileSync(path, "utf8"));

const fail = (message: string): never => {
  console.error(`check-sync-install: ${message}`);
  process.exit(1);
};

const run = (command: string, args: ReadonlyArray<string>, cwd: string) => {
  const line = Array.join([command, ...args], " ");
  console.log(`$ ${line}`);
  const result = spawnSync(command, args, { cwd, stdio: "inherit" });

  if (result.error !== undefined) throw result.error;

  if (result.status !== 0) fail(`${line} exited with ${String(result.status)}`);
};

const workDir =
  process.argv[2] === undefined
    ? mkdtempSync(join(tmpdir(), "streamsy-sync-install-"))
    : resolve(process.argv[2]);

const tarballDir = join(workDir, "tarballs");

const consumerDir = join(workDir, "consumer");

if (existsSync(consumerDir) || existsSync(tarballDir)) {
  fail(`${workDir} already holds a run. Pass an empty or new directory.`);
}

mkdirSync(tarballDir, { recursive: true });

mkdirSync(consumerDir, { recursive: true });

console.log(`Work dir: ${workDir}`);

const packed = Array.map(packageDirs, (dir) => {
  const packageDir = join(repoRoot, "packages", dir);
  const manifest = readManifest(join(packageDir, "package.json"));

  if (!existsSync(join(packageDir, "dist"))) {
    fail(`packages/${dir}/dist is missing. Run \`bun run build\` first.`);
  }

  const before = new Set(readdirSync(tarballDir));
  run("bun", ["pm", "pack", "--destination", tarballDir], packageDir);
  const added = Array.filter(readdirSync(tarballDir), (file) => !before.has(file));

  if (added.length !== 1) {
    fail(`expected one tarball for ${manifest.name}, got ${Array.join(added, ", ")}`);
  }

  return { name: manifest.name, version: manifest.version, spec: `file:../tarballs/${added[0]}` };
});

const tarballs = Record.fromEntries(Array.map(packed, ({ name, spec }) => [name, spec] as const));

const effectVersion = Schema.decodeSync(
  Schema.fromJsonString(
    Schema.Struct({ devDependencies: Schema.Record(Schema.String, Schema.String) }),
  ),
)(readFileSync(join(repoRoot, "package.json"), "utf8")).devDependencies.effect;

if (effectVersion === undefined) fail("the root package.json has no effect devDependency");

writeFileSync(
  join(consumerDir, "package.json"),
  `${JSON.stringify(
    {
      name: "sync-install-check",
      private: true,
      type: "module",
      dependencies: { ...tarballs, effect: effectVersion },
      overrides: tarballs,
    },
    null,
    2,
  )}\n`,
);

run("npm", ["install", "--no-audit", "--no-fund", "--ignore-scripts"], consumerDir);

// The published manifest must not make consumers install from pkg.pr.new.
const installed = readManifest(join(consumerDir, "node_modules/@streamsy/sync/package.json"));

for (const [field, deps] of [
  ["dependencies", installed.dependencies],
  ["peerDependencies", installed.peerDependencies],
  ["optionalDependencies", installed.optionalDependencies],
] as const) {
  if (Array.some(Record.values(deps ?? {}), (spec) => spec.includes("pkg.pr.new"))) {
    fail(`@streamsy/sync ${field} holds a pkg.pr.new URL`);
  }
}

if (existsSync(join(consumerDir, "node_modules/@effect/ui"))) {
  fail("npm installed @effect/ui, but the adapter imports effect/ui from effect");
}

for (const { name, version } of packed) {
  const resolved = readManifest(join(consumerDir, "node_modules", name, "package.json")).version;

  if (resolved !== version) fail(`${name} resolved to ${resolved}, not the local ${version}`);
}

writeFileSync(
  join(consumerDir, "check.mjs"),
  `import assert from "node:assert/strict";

const root = await import("@streamsy/sync");
assert.equal(typeof root.Sync, "object", "@streamsy/sync exports Sync");

const testing = await import("@streamsy/sync/testing");
assert.equal(typeof testing.Sync, "object", "@streamsy/sync/testing exports Sync");

// The adapter imports effect/ui, which the effect peer provides.
const effectUi = await import("@streamsy/sync/effect-ui");
assert.equal(typeof effectUi.Live, "object", "@streamsy/sync/effect-ui exports Live");

const effectUiTesting = await import("@streamsy/sync/effect-ui/testing");
assert.equal(typeof effectUiTesting.Live, "object", "@streamsy/sync/effect-ui/testing exports Live");

console.log("every @streamsy/sync entry point imports with effect as the only other package");
`,
);

run("node", ["check.mjs"], consumerDir);
