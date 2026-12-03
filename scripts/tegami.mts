import { Array } from "effect";
import { tegami } from "tegami";
import type { TegamiPlugin } from "tegami";
import { runCli } from "tegami/cli";
import { github } from "tegami/plugins/github";

/** Keep Streamsy's shared v<version> tag and GitHub release. */
const sharedReleaseTag = (): TegamiPlugin => ({
  enforce: "post",
  initPublishPlan({ plan }) {
    const versions = new Set<string>();

    for (const [id, packagePlan] of plan.packages) {
      const pkg = this.graph.get(id);

      if (pkg?.group?.name !== "streamsy" || pkg.version === undefined) {
        continue;
      }

      versions.add(pkg.version);
      packagePlan.git ??= {};
      packagePlan.git.tag = `v${pkg.version}`;
    }

    if (versions.size > 1) {
      throw new Error(
        `Streamsy release packages have mismatched versions: ${Array.join([...versions], ", ")}`,
      );
    }
  },
  name: "streamsy-shared-release-tag",
});

/**
 * Keep held packages at their current version. `ignore` keeps a package out of
 * the release, but Tegami 1.5.0's npm plugin still gives it a patch bump when a
 * workspace dependency bumps. Runs before the npm plugin writes package.json.
 */
const holdVersions = (names: ReadonlyArray<string>): TegamiPlugin => ({
  applyDraft(draft) {
    for (const name of names) {
      draft.getPackageDrafts().delete(`npm:${name}`);
    }
  },
  enforce: "pre",
  name: "streamsy-hold-versions",
});

// Packages in the `streamsy` group to keep out of a release. Tegami deletes the
// notes of an ignored package unreleased, so keep a held package's notes
// outside .tegami/ until it is released. To release it, remove it from this
// list, move its notes back to .tegami/ and set its version to the group's
// current version (see "New packages" in docs/releasing.md). Empty: nothing is
// held. @streamsy/sync was held here until 0.16.0.
const held: ReadonlyArray<string> = [];

// Tegami matches each pattern against the package name and its internal id
// (`npm:<name>`). Use a list of names: a negative regex removes every package.
const paper = tegami({
  groups: {
    streamsy: {
      syncBump: true,
      syncGitTag: true,
    },
  },
  ignore: [
    ...held,
    "durable-streams",
    "@streamsy/conformance-tests",
    "@streamsy/docs-snippets",
    "@streamsy/issue-tracker-demo-contract",
    "@streamsy/test-support",
    "@streamsy/y-durable-streams",
    "bugsy",
    "fold-agent-example",
    "hackernews-newest-stream",
    "hex-board",
    "issue-tracker-demo",
    "issue-tracker-demo-atom",
    "issue-tracker-demo-effect-ui",
    "issue-tracker-demo-event-sourced",
    "issue-tracker-demo-foldkit",
    "issue-tracker-demo-foldkit-views",
    "memory-server",
    "platform-matrix",
  ],
  npm: {
    client: "bun",
    trustedPublish: {
      provider: "github",
      workflow: "publish.yml",
    },
  },
  packages: {
    "@streamsy/alchemy": { group: "streamsy" },
    "@streamsy/cloudflare": { group: "streamsy" },
    "@streamsy/core": { group: "streamsy" },
    "@streamsy/http": { group: "streamsy" },
    "@streamsy/postgres-cdc": { group: "streamsy" },
    "@streamsy/projection": { group: "streamsy" },
    "@streamsy/serve": { group: "streamsy" },
    "@streamsy/storage": { group: "streamsy" },
    "@streamsy/sync": { group: "streamsy" },
    "@streamsy/views": { group: "streamsy" },
  },
  plugins: [
    github({
      repo: "gingerhendrix/streamsy",
      versionPr: {
        base: "main",
      },
    }),
    sharedReleaseTag(),
    holdVersions(held),
  ],
});

await runCli(paper);
