/* oxlint-disable effecttsgo/prefer-effect-array, effecttsgo/prefer-effect-record -- A text codemod for consumer repositories: it reads files and JSON with plain Node APIs and no Effect runtime. */
/**
 * Streamsy 0.18 codemod: `@streamsy/http`.
 *
 * Rewrites imports and calls for the move of `Http`, `RemoteStreams`, the
 * `Serve` routes and the Bun, Node and Deno listeners into `@streamsy/http`:
 *
 * - `Http` from `@streamsy/core` and `Serve` from `@streamsy/serve` become one
 *   `Http` from `@streamsy/http`. `Serve.route` becomes `Http.get`,
 *   `Serve.layer` becomes `Http.serve`, `Serve.LayerOptions` becomes
 *   `Http.ServeOptions`, and `Serve.stream` and `Serve.state` become
 *   `Http.read`. Every other `Serve.x` becomes `Http.x`.
 * - `Http.app`, `Http.streamPath`, `Http.ShutdownSignal`,
 *   `Http.layerShutdownSignal`, `Http.checkReadOptions`, the live frame helpers
 *   and their types move to `@streamsy/http/adapter`, as `HttpAdapter.x`.
 * - `@streamsy/core/remote` becomes `@streamsy/http`.
 * - `@streamsy/core/http` becomes `@streamsy/http/adapter`.
 * - The raw `routes` from `@streamsy/core/protocol` moves to
 *   `@streamsy/http/adapter`.
 * - `@streamsy/serve/bun`, `/node` and `/deno` become `@streamsy/http/bun`,
 *   `/node` and `/deno`. `nodeSqliteCompat` moves to `@streamsy/storage/deno`.
 * - A `package.json` beside rewritten files gains `@streamsy/http` (and
 *   `@streamsy/storage` for `nodeSqliteCompat`) and loses `@streamsy/serve`
 *   when nothing in its folder imports `@streamsy/serve` any more.
 *
 * - The contract protocol is deleted. In a file that already imports `Http`
 *   from `@streamsy/http`, `Http.stream` and `Http.state` become `Http.read`
 *   and `Http.ContractReadOptions` becomes `Http.ReadOptions`. The codemod
 *   warns about what it cannot rewrite: the `contract` option, imports of
 *   `@streamsy/serve/contract` or `@streamsy/http/contract`,
 *   `PublicErrorSchema`, the deleted error classes and the
 *   `x-streamsy-*` contract headers.
 *
 * It is text based and idempotent: run it again after a rebase. It prints
 * every file it changed and every spot it could not rewrite safely.
 *
 * Usage: bun scripts/codemods/0.18-http.ts [--dry-run] <path>...
 * With no path it runs on the current directory.
 */
import { readdirSync, readFileSync, statSync, writeFileSync, existsSync } from "node:fs";
import { dirname, join, relative } from "node:path";

const SOURCE_EXTENSIONS = [".ts", ".tsx", ".mts", ".cts", ".js", ".mjs", ".jsx", ".md", ".mdx"];

const SKIP_DIRS = new Set([
  "node_modules",
  "dist",
  ".git",
  ".wrangler",
  ".alchemy",
  ".astro",
  ".output",
  ".next",
  ".turbo",
  ".vinxi",
  "coverage",
]);

/** `Serve.x` to `Http.y`. A name not listed keeps its name. */
const serveRename = (member: string): string => {
  switch (member) {
    case "route":
      return "get";
    case "layer":
      return "serve";
    case "LayerOptions":
      return "ServeOptions";
    case "stream":
    case "state":
      return "read";
    default:
      return member;
  }
};

/** Members of core's `Http` that move to `@streamsy/http/adapter`. */
const ADAPTER_MEMBERS = new Set([
  "app",
  "HttpOptions",
  "streamPath",
  "checkReadOptions",
  "ShutdownSignal",
  "layerShutdownSignal",
  "ShutdownSignalService",
  "LIVE_SOCKET_PROTOCOL",
  "LIVE_PING",
  "LIVE_PONG",
  "LiveCloseCode",
  "openFrame",
  "controlFrame",
  "nextCursor",
  "closeCodeForStatus",
  "isLiveUpgrade",
  "upgradeRequired",
  "LiveBatch",
  "LiveControlFrame",
  "LiveOpenFrame",
  "HttpLiveMode",
]);

/** Named exports of `@streamsy/core/http` that stay on the `Http` namespace only. */
const HTTP_ONLY_MEMBERS = new Set(["routes", "RoutesOptions", "Access", "read", "ReadOptions"]);

interface Specifier {
  readonly name: string;
  readonly local: string;
  readonly typeOnly: boolean;
}

interface ImportDecl {
  readonly start: number;
  readonly end: number;
  readonly typeOnly: boolean;
  readonly source: string;
  /** Set for `import * as X`. */
  readonly namespace?: string;
  readonly named?: ReadonlyArray<Specifier>;
}

const IMPORT_RE =
  /import\s+(type\s+)?(\{[^}]*\}|\*\s+as\s+[A-Za-z_$][\w$]*)\s+from\s+(["'])([^"']+)\3;?/g;

function parseImports(text: string): ImportDecl[] {
  const out: ImportDecl[] = [];

  for (const match of text.matchAll(IMPORT_RE)) {
    const [whole, typeKw, clause, , source] = match;
    const start = match.index;
    const base = { start, end: start + whole.length, typeOnly: typeKw !== undefined, source };

    if (clause.startsWith("*")) {
      out.push({ ...base, namespace: clause.replace(/^\*\s+as\s+/, "").trim() });
      continue;
    }

    const named = clause
      .slice(1, -1)
      .split(",")
      .map((part) => part.trim())
      .filter((part) => part.length > 0)
      .map((part): Specifier => {
        const typeOnly = part.startsWith("type ");
        const bare = typeOnly ? part.slice(5).trim() : part;
        const [name, local] = bare.split(/\s+as\s+/);

        return { name: name.trim(), local: (local ?? name).trim(), typeOnly };
      });

    out.push({ ...base, named });
  }

  return out;
}

function renderSpecifier(spec: Specifier, declTypeOnly: boolean): string {
  const alias = spec.local === spec.name ? spec.name : `${spec.name} as ${spec.local}`;

  return spec.typeOnly && !declTypeOnly ? `type ${alias}` : alias;
}

function renderNamed(specs: ReadonlyArray<Specifier>, source: string, typeOnly: boolean): string {
  const unique = new Map<string, Specifier>();

  for (const spec of specs) {
    const previous = unique.get(spec.local);
    // A value import wins over a type import of the same binding.
    unique.set(spec.local, previous && !previous.typeOnly ? previous : spec);
  }

  const all = [...unique.values()];
  const allTypes = typeOnly || all.every((spec) => spec.typeOnly);
  const body = all.map((spec) => renderSpecifier(spec, allTypes)).join(", ");

  return `import ${allTypes ? "type " : ""}{ ${body} } from "${source}";`;
}

interface FileResult {
  readonly text: string;
  readonly warnings: string[];
  readonly needs: Set<"http" | "storage">;
}

const escape = (value: string) => value.replace(/[$]/g, "\\$");

/** Rewrite `local.member` (not `x.local.member`) with `rename`. */
function renameMembers(
  text: string,
  local: string,
  rename: (member: string) => string | undefined,
): string {
  const re = new RegExp(`(?<![\\w$.])${escape(local)}\\.([A-Za-z_$][\\w$]*)`, "g");

  return text.replace(re, (whole, member: string) => rename(member) ?? whole);
}

const renamedLocal = (local: string) => (local === "Serve" ? "Http" : local);

function transform(original: string): FileResult {
  const warnings: string[] = [];
  const needs = new Set<"http" | "storage">();
  let text = original;

  const touches =
    /@streamsy\/serve(?!\/contract)|@streamsy\/core\/(http|remote)|@streamsy\/core\/protocol|@streamsy\/core["']/.test(
      text,
    );

  if (!touches) return { text, warnings, needs };

  // Imports are rewritten from the last to the first, so offsets stay valid.
  const imports = parseImports(text);
  // New import lines grouped by the position of the first import they replace.
  const httpRoot: Specifier[] = [];
  const adapter: Specifier[] = [];
  const storageDeno: Specifier[] = [];
  let anchor: number | undefined;
  let adapterNamespaceNeeded = false;
  const serveLocals: string[] = [];
  const coreHttpLocals: string[] = [];
  const edits: Array<{ start: number; end: number; replacement: string }> = [];

  const mark = (decl: ImportDecl) => {
    if (anchor === undefined || decl.start < anchor) anchor = decl.start;
  };

  for (const decl of imports) {
    const { source } = decl;

    if (source === "@streamsy/serve") {
      if (decl.namespace !== undefined) {
        warnings.push(`import * as ${decl.namespace} from "@streamsy/serve": rewrite by hand`);
        continue;
      }

      for (const spec of decl.named ?? []) {
        if (spec.name === "Serve") {
          serveLocals.push(spec.local);
          httpRoot.push({
            name: "Http",
            local: spec.local === "Serve" ? "Http" : spec.local,
            typeOnly: spec.typeOnly || decl.typeOnly,
          });
        } else httpRoot.push({ ...spec, typeOnly: spec.typeOnly || decl.typeOnly });
      }

      mark(decl);
      edits.push({ start: decl.start, end: decl.end, replacement: "" });
      continue;
    }

    const listener = /^@streamsy\/serve\/(bun|node|deno)$/.exec(source);

    if (listener) {
      const target = `@streamsy/http/${listener[1]}`;

      if (decl.namespace !== undefined) {
        edits.push({
          start: decl.start,
          end: decl.end,
          replacement: `import ${decl.typeOnly ? "type " : ""}* as ${decl.namespace} from "${target}";`,
        });

        if (
          listener[1] === "deno" &&
          new RegExp(`\\b${decl.namespace}\\.nodeSqliteCompat\\b`).test(text)
        )
          warnings.push(
            `${decl.namespace}.nodeSqliteCompat: import it from "@streamsy/storage/deno"`,
          );
        continue;
      }

      const kept = (decl.named ?? []).filter((spec) => spec.name !== "nodeSqliteCompat");
      const moved = (decl.named ?? []).filter((spec) => spec.name === "nodeSqliteCompat");
      storageDeno.push(...moved);

      if (moved.length > 0) needs.add("storage");

      edits.push({
        start: decl.start,
        end: decl.end,
        replacement:
          kept.length > 0
            ? renderNamed(kept, target, decl.typeOnly) +
              (moved.length > 0
                ? `\n${renderNamed(moved, "@streamsy/storage/deno", decl.typeOnly)}`
                : "")
            : renderNamed(moved, "@streamsy/storage/deno", decl.typeOnly),
      });
      needs.add("http");
      continue;
    }

    if (source === "@streamsy/core" && decl.named !== undefined) {
      const http = decl.named.filter((spec) => spec.name === "Http");

      if (http.length === 0) continue;

      for (const spec of http) {
        coreHttpLocals.push(spec.local);
        httpRoot.push({ ...spec, typeOnly: spec.typeOnly || decl.typeOnly });
      }

      const rest = decl.named.filter((spec) => spec.name !== "Http");
      mark(decl);
      edits.push({
        start: decl.start,
        end: decl.end,
        replacement: rest.length > 0 ? renderNamed(rest, source, decl.typeOnly) : "",
      });
      continue;
    }

    if (source === "@streamsy/core/remote") {
      if (decl.namespace !== undefined) {
        warnings.push(
          `import * as ${decl.namespace} from "@streamsy/core/remote": rewrite by hand`,
        );
        continue;
      }

      httpRoot.push(
        ...(decl.named ?? []).map((spec) => ({
          ...spec,
          typeOnly: spec.typeOnly || decl.typeOnly,
        })),
      );
      mark(decl);
      edits.push({ start: decl.start, end: decl.end, replacement: "" });
      continue;
    }

    if (source === "@streamsy/core/http") {
      if (decl.namespace !== undefined) {
        const ns = decl.namespace;

        if (new RegExp(`\\b${ns}\\.(${[...HTTP_ONLY_MEMBERS].join("|")})\\b`).test(text))
          warnings.push(`${ns}.routes, .read or their options: use Http from "@streamsy/http"`);
        edits.push({
          start: decl.start,
          end: decl.end,
          replacement: `import ${decl.typeOnly ? "type " : ""}* as ${ns} from "@streamsy/http/adapter";`,
        });
        needs.add("http");
        continue;
      }

      for (const spec of decl.named ?? []) {
        if (HTTP_ONLY_MEMBERS.has(spec.name)) {
          warnings.push(
            `${spec.name} from "@streamsy/core/http": use Http.${spec.name} from "@streamsy/http"`,
          );
          continue;
        }

        adapter.push({ ...spec, typeOnly: spec.typeOnly || decl.typeOnly });
      }

      const unresolved = (decl.named ?? []).filter((spec) => HTTP_ONLY_MEMBERS.has(spec.name));
      mark(decl);
      edits.push({
        start: decl.start,
        end: decl.end,
        replacement:
          unresolved.length > 0
            ? renderNamed(unresolved, "@streamsy/core/http", decl.typeOnly)
            : "",
      });
      continue;
    }

    if (source === "@streamsy/core/protocol" && decl.named !== undefined) {
      const raw = decl.named.filter((spec) => spec.name === "routes");

      if (raw.length === 0) continue;

      adapter.push(...raw.map((spec) => ({ ...spec, typeOnly: spec.typeOnly || decl.typeOnly })));
      const rest = decl.named.filter((spec) => spec.name !== "routes");
      mark(decl);
      edits.push({
        start: decl.start,
        end: decl.end,
        replacement: rest.length > 0 ? renderNamed(rest, source, decl.typeOnly) : "",
      });
    }
  }

  if (edits.length === 0) return { text, warnings, needs };

  for (const edit of edits) if (anchor === undefined || edit.start < anchor) anchor = edit.start;

  // Member rewrites run on the whole text before the import edits, but must not
  // touch the import lines themselves, which contain no `X.` member access.
  const httpLocalNames = new Set(httpRoot.flatMap((s) => (s.name === "Http" ? [s.local] : [])));

  if (httpLocalNames.size > 1)
    warnings.push(`two different Http bindings (${[...httpLocalNames].join(", ")}): merge by hand`);

  // A local `Http` that does not come from Streamsy would clash.
  if (
    serveLocals.includes("Serve") &&
    coreHttpLocals.length === 0 &&
    /(?:^|[\s;])(?:import\s+\*\s+as\s+Http\b|(?:const|let|class|function|namespace)\s+Http\b|import\s+(?:type\s+)?\{[^}]*\bHttp\b[^}]*\}\s+from\s+["'](?!@streamsy))/m.test(
      text,
    )
  ) {
    warnings.push("the file already binds `Http`: rewrite `Serve` by hand");

    return { text: original, warnings, needs: new Set() };
  }

  const memberEdits = (input: string): string => {
    let out = input;

    for (const local of serveLocals) {
      const target = renamedLocal(local);
      out = renameMembers(out, local, (member) => `${target}.${serveRename(member)}`);

      // `typeof Serve` is the one bare use.
      if (local === "Serve") out = out.replace(/\btypeof Serve\b/g, "typeof Http");
    }

    for (const local of coreHttpLocals) {
      out = renameMembers(out, local, (member) => {
        if (!ADAPTER_MEMBERS.has(member)) return undefined;
        adapterNamespaceNeeded = true;

        return `HttpAdapter.${member}`;
      });
    }

    return out;
  };

  // Apply import edits from the end, and insert the new imports at the anchor.
  const sorted = edits.toSorted((a, b) => b.start - a.start);
  const pieces: string[] = [];
  let cursor = text.length;

  for (const edit of sorted) {
    const end =
      edit.replacement === "" && text[edit.end] === "\n" && edit.end < cursor
        ? edit.end + 1
        : edit.end;

    pieces.unshift(memberEdits(text.slice(end, cursor)));
    pieces.unshift(edit.replacement);
    cursor = edit.start;
  }

  pieces.unshift(memberEdits(text.slice(0, cursor)));
  text = pieces.join("");

  const added: string[] = [];

  // A binding whose every use moved to `HttpAdapter` is no longer needed.
  const used = (local: string) => new RegExp(`(?<![\\w$.])${escape(local)}(?![\\w$])`).test(text);
  const httpRootUsed = httpRoot.filter((spec) => used(spec.local));
  httpRoot.length = 0;
  httpRoot.push(...httpRootUsed);

  if (httpRoot.length > 0) {
    added.push(renderNamed(httpRoot, "@streamsy/http", false));
    needs.add("http");
  }

  if (adapterNamespaceNeeded) {
    added.push(`import * as HttpAdapter from "@streamsy/http/adapter";`);
    needs.add("http");
  }

  if (adapter.length > 0) {
    added.push(renderNamed(adapter, "@streamsy/http/adapter", false));
    needs.add("http");
  }

  if (storageDeno.length > 0 && !text.includes('"@streamsy/storage/deno"')) {
    added.push(renderNamed(storageDeno, "@streamsy/storage/deno", false));
  }

  if (added.length > 0 && anchor !== undefined) {
    // The anchor is the start of the first replaced import in the original text.
    // Find the same place in the edited text: the edits before it are empty.
    const before = original.slice(0, anchor);
    const editedBefore = memberEdits(before);
    const at = editedBefore.length;
    text = `${text.slice(0, at)}${added.join("\n")}\n${text.slice(at)}`;
  }

  return { text, warnings, needs };
}

/**
 * In Markdown, each fenced code block is its own module, so imports are
 * rewritten block by block. Every block and the prose get the `Serve.x`
 * renames; the prose also gets the listener and remote import paths.
 */
function transformDoc(original: string): FileResult {
  const warnings: string[] = [];
  const needs = new Set<"http" | "storage">();
  const parts = original.split(/(^```[^\n]*\n[\s\S]*?^```)/m);

  const text = parts
    .map((part, index) => {
      if (index % 2 === 1) {
        const open = part.indexOf("\n") + 1;
        const close = part.lastIndexOf("```");
        const result = transform(part.slice(open, close));
        warnings.push(...result.warnings);

        for (const need of result.needs) needs.add(need);

        // An excerpt can use `Serve.x` without its import; rename it too.
        const code = renameMembers(result.text, "Serve", (member) => `Http.${serveRename(member)}`);

        return part.slice(0, open) + code + part.slice(close);
      }

      if (!/@streamsy\/serve|Serve\./.test(part)) return part;

      return renameMembers(part, "Serve", (member) => `Http.${serveRename(member)}`)
        .replace(/@streamsy\/serve\/(bun|node|deno)\b/g, "@streamsy/http/$1")
        .replace(/@streamsy\/core\/remote\b/g, "@streamsy/http");
    })
    .join("");

  return { text, warnings, needs };
}

/** Members of the post-A2 `Http` that the contract deletion renames. */
const contractRename = (member: string): string | undefined => {
  switch (member) {
    case "stream":
    case "state":
      return "read";
    case "ContractReadOptions":
      return "ReadOptions";
    default:
      return undefined;
  }
};

const CONTRACT_LEFTOVERS: ReadonlyArray<readonly [RegExp, string]> = [
  [/@streamsy\/(serve|http)\/contract\b/, "the contract subpath is deleted"],
  [/\bPublicErrorSchema\b/, "PublicErrorSchema is deleted"],
  [
    /\b(ResumeRejected|ContractChanged|ProtocolVersionUnsupported|TransportUnavailable|WireEncodeFailed|ServeError)\b/,
    "the contract error classes are deleted: read errors answer as the protocol routes do",
  ],
  [
    /x-streamsy-(stream|state|value)-(contract|version)|x-streamsy-state-reset/,
    "the contract headers are gone",
  ],
  [
    /[{,]\s*contract\s*:/,
    "a `contract` option on Http.mount, Http.read or Http.value is deleted: put a version in the URL",
  ],
];

/**
 * The contract deletion. `Http` locals bound to `@streamsy/http` get the
 * renames; Markdown gets them on the literal `Http`. Leftovers are warned
 * about, never rewritten.
 */
function contractEdits(original: string, isDoc: boolean): FileResult {
  const warnings: string[] = [];
  let text = original;

  if (!/@streamsy\//.test(original) && !(isDoc && /\bHttp\./.test(original)))
    return { text, warnings, needs: new Set() };

  const locals = new Set<string>(isDoc ? ["Http"] : []);

  for (const decl of parseImports(original))
    if (decl.source === "@streamsy/http")
      for (const spec of decl.named ?? []) if (spec.name === "Http") locals.add(spec.local);

  for (const local of locals)
    text = renameMembers(text, local, (member) => {
      const renamed = contractRename(member);

      return renamed === undefined ? undefined : `${local}.${renamed}`;
    });

  for (const [pattern, message] of CONTRACT_LEFTOVERS)
    if (pattern.test(text)) warnings.push(message);

  return { text, warnings, needs: new Set() };
}

function walk(path: string, files: string[], manifests: string[]) {
  const stat = statSync(path);

  if (stat.isDirectory()) {
    for (const entry of readdirSync(path)) {
      if (SKIP_DIRS.has(entry)) continue;
      walk(join(path, entry), files, manifests);
    }

    return;
  }

  if (path.endsWith("package.json")) manifests.push(path);
  else if (SOURCE_EXTENSIONS.some((ext) => path.endsWith(ext)) && !path.endsWith("CHANGELOG.md"))
    files.push(path);
}

/** Tests, fixtures and test support need only a dev dependency. */
const isTestPath = (path: string) =>
  /(^|\/)(test|tests|__tests__|test-support|e2e)\//.test(path) ||
  /\.(test|spec|type-test)\.[cm]?[jt]sx?$/.test(path);

/** Folders that hold their own package.json own the files under them. */
function ownerOf(file: string, manifestDirs: ReadonlySet<string>): string | undefined {
  let dir = dirname(file);

  for (;;) {
    if (manifestDirs.has(dir)) return dir;
    const parent = dirname(dir);

    if (parent === dir) return undefined;
    dir = parent;
  }
}

const SECTION_RE = /"(dependencies|devDependencies|peerDependencies)"(\s*):(\s*)\{([^}]*)\}/g;

const ENTRY_RE = /"([^"]+)"\s*:\s*"([^"]*)"/g;

/**
 * Edit the dependency sections of a manifest as text, so every other field and
 * its formatting stays as it was.
 */
function updateManifest(
  path: string,
  needs: ReadonlySet<"http" | "storage">,
  runtime: boolean,
  stillUsesServe: boolean,
  dryRun: boolean,
): boolean {
  const raw = readFileSync(path, "utf8");
  const name = /^\s*"name"\s*:\s*"([^"]+)"/m.exec(raw)?.[1];
  const sections = new Map<string, Map<string, string>>();

  for (const match of raw.matchAll(SECTION_RE))
    sections.set(
      match[1],
      new Map(Array.from(match[4].matchAll(ENTRY_RE), (entry) => [entry[1], entry[2]])),
    );

  const sectionOf = (dep: string) => [...sections].find(([, deps]) => deps.has(dep))?.[0];

  const onStreamsy = [...sections.values()].some((deps) =>
    [...deps.keys()].some((dep) => dep.startsWith("@streamsy/")),
  );

  const touched = new Set<string>();

  const add = (dep: string) => {
    if (!onStreamsy || sectionOf(dep) !== undefined || name === dep) return;
    // Source code needs a dependency; tests and Markdown only need a dev dependency.
    const preferred = runtime ? "dependencies" : "devDependencies";

    const like = sections.has(preferred)
      ? preferred
      : (sectionOf("@streamsy/serve") ?? sectionOf("@streamsy/core"));

    const deps = like === undefined ? undefined : sections.get(like);
    const core = sectionOf("@streamsy/core");

    if (like === undefined || deps === undefined) return;

    deps.set(
      dep,
      deps.get("@streamsy/serve") ??
        deps.get("@streamsy/core") ??
        (core === undefined ? undefined : sections.get(core)?.get("@streamsy/core")) ??
        "workspace:*",
    );
    touched.add(like);
  };

  if (needs.has("http")) add("@streamsy/http");

  if (needs.has("storage")) add("@streamsy/storage");

  if (!stillUsesServe && name !== "@streamsy/serve")
    for (const [section, deps] of sections)
      if (deps.delete("@streamsy/serve")) touched.add(section);

  if (touched.size === 0) return false;

  const text = raw.replace(
    SECTION_RE,
    (whole, section: string, before: string, after: string, body: string) => {
      const deps = sections.get(section);

      if (!touched.has(section) || deps === undefined) return whole;
      const indent = /\n(\s*)"/.exec(body)?.[1] ?? "    ";
      const close = /\n(\s*)$/.exec(body)?.[1] ?? "  ";

      const entries = [...deps]
        .toSorted(([a], [b]) => a.localeCompare(b))
        .map(([dep, spec]) => `${indent}"${dep}": "${spec}"`);

      return `"${section}"${before}:${after}{\n${entries.join(",\n")}\n${close}}`;
    },
  );

  if (!dryRun) writeFileSync(path, text);

  return true;
}

function main() {
  const args = process.argv.slice(2);
  const dryRun = args.includes("--dry-run");
  const roots = args.filter((arg) => !arg.startsWith("--"));
  const files: string[] = [];
  const manifests: string[] = [];

  for (const root of roots.length > 0 ? roots : ["."]) walk(root, files, manifests);

  const manifestDirs = new Set(manifests.map((path) => dirname(path)));
  const needsByOwner = new Map<string, Set<"http" | "storage">>();
  const serveUsers = new Set<string>();
  const runtimeOwners = new Set<string>();
  let changedFiles = 0;

  for (const file of files) {
    const original = readFileSync(file, "utf8");
    const isDoc = file.endsWith(".md") || file.endsWith(".mdx");
    const moved = isDoc ? transformDoc(original) : transform(original);
    const contract = contractEdits(moved.text, isDoc);
    const { needs } = moved;
    const { text } = contract;
    const warnings = [...moved.warnings, ...contract.warnings];
    const owner = ownerOf(file, manifestDirs);

    for (const warning of warnings) console.warn(`warn ${relative(".", file)}: ${warning}`);

    if (owner !== undefined) {
      const ownerNeeds = needsByOwner.get(owner) ?? new Set();

      for (const need of needs) ownerNeeds.add(need);

      if (/@streamsy\/http/.test(text)) ownerNeeds.add("http");
      needsByOwner.set(owner, ownerNeeds);

      if (
        /@streamsy\/(http|storage\/deno)/.test(text) &&
        !isDoc &&
        !isTestPath(relative(owner, file))
      )
        runtimeOwners.add(owner);

      if (/["']@streamsy\/serve(\/contract)?["']/.test(text)) serveUsers.add(owner);
    }

    if (text !== original) {
      changedFiles += 1;
      console.log(`rewrote ${relative(".", file)}`);

      if (!dryRun) writeFileSync(file, text);
    }
  }

  for (const manifest of manifests) {
    const dir = dirname(manifest);

    if (!existsSync(manifest)) continue;
    const needs = needsByOwner.get(dir) ?? new Set();

    if (updateManifest(manifest, needs, runtimeOwners.has(dir), serveUsers.has(dir), dryRun))
      console.log(`updated ${relative(".", manifest)}`);
  }

  console.log(`${dryRun ? "would rewrite" : "rewrote"} ${changedFiles} files`);
}

main();
