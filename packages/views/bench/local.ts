// Measure a board per project over the current rows of one workspace.
import { Streamsy } from "@streamsy/core";
import { Array, Effect, Order, Schema } from "effect";
import { View, type LocalInputChange, type ParameterExpressions } from "../src/index.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- Compile the same local definition with the seed optimization bypassed.
import { makeLocal } from "../src/local.ts";

const projectCount = 20;

const issueCount = 10_000;

const samples = 20;

const workspaceId = "bench";

const timestamp = "2026-11-28T00:00:00.000Z";

const statuses = ["open", "in_progress", "done"] as const;

const Project = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  description: Schema.String,
  createdAt: Schema.String,
});

const Issue = Schema.Struct({
  id: Schema.String,
  projectId: Schema.String,
  title: Schema.String,
  status: Schema.Literals(statuses),
  createdAt: Schema.String,
  updatedAt: Schema.String,
  updatedBy: Schema.optionalKey(Schema.String),
});

class Workspaces extends Streamsy.state<Workspaces>()(
  "Views/Bench/Workspaces",
  "workspace/:workspaceId",
  {
    params: { workspaceId: Schema.String },
    collections: {
      project: { schema: Project, key: "id" },
      issue: { schema: Issue, key: "id" },
    },
  },
) {}

const projects = View.from(Workspaces, "project");

const issues = View.from(Workspaces, "issue");

const params = { ...Workspaces.paramCodecs, projectId: Schema.String };

const definition = {
  id: "board",
  params,
  views: ({ projectId }: ParameterExpressions<typeof params>) => {
    const selected = issues.where((issue) => issue.projectId.eq(projectId));

    return {
      board: selected.join(projects, {
        as: "project",
        on: (issue, project) => issue.projectId.eq(project.id),
      }),
      counts: selected
        .groupBy((issue) => ({ status: issue.status }))
        .aggregate(() => ({ count: View.count() })),
    };
  },
};

const filtered = View.local(definition);

const unfiltered = makeLocal(definition, "unfiltered");

type SeedRow = Extract<LocalInputChange, { readonly kind: "upsert" }>;

const project = (index: number): SeedRow => ({
  state: Workspaces.key,
  collection: "project",
  kind: "upsert",
  key: `p${index}`,
  value: { id: `p${index}`, name: `Project ${index}`, description: "", createdAt: timestamp },
});

const issue = (
  index: number,
  status = statuses[Math.floor(index / projectCount) % statuses.length]!,
): SeedRow => ({
  state: Workspaces.key,
  collection: "issue",
  kind: "upsert",
  key: `i${index}`,
  value: {
    id: `i${index}`,
    projectId: `p${index % projectCount}`,
    title: `Issue ${index}`,
    status,
    createdAt: timestamp,
    updatedAt: timestamp,
  },
});

const seed = [
  ...Array.makeBy(projectCount, project),
  ...Array.makeBy(issueCount, (index) => issue(index)),
];

const heap = () => {
  Bun.gc(true);

  return process.memoryUsage().heapUsed;
};

const median = (values: readonly number[]) => {
  const sorted = Array.sort(values, Order.Number);
  const middle = Math.floor(sorted.length / 2);

  return sorted.length % 2 === 0 ? (sorted[middle - 1]! + sorted[middle]!) / 2 : sorted[middle]!;
};

const warmup = (board: typeof filtered) =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      for (let index = 0; index < 3; index++) {
        const circuit = yield* host.transaction(
          board.open(host, { workspaceId, projectId: "p0" }, { seed }),
        );

        yield* host.transaction(circuit.apply([issue(0, "done")]));
        yield* host.transaction(circuit.close);
      }
    }),
  );

const measure = (mode: "filtered" | "unfiltered", circuitCount: 1 | 20) =>
  Effect.scoped(
    Effect.gen(function* () {
      const board = mode === "filtered" ? filtered : unfiltered;
      const host = yield* View.localHost;
      const circuits: Effect.Success<ReturnType<typeof board.open>>[] = [];
      const seedMs: number[] = [];
      const applyMs: number[] = [];
      const before = heap();

      for (let index = 0; index < samples; index++) {
        const projectId = `p${index % circuitCount}`;
        const start = performance.now();

        const circuit = yield* host.transaction(
          board.open(host, { workspaceId, projectId }, { seed }),
        );

        seedMs.push(performance.now() - start);

        if (circuit.rows().board.length !== issueCount / projectCount)
          throw new Error("Unexpected seed size");

        if (circuitCount === 1 && index + 1 < samples) yield* host.transaction(circuit.close);
        else circuits.push(circuit);
      }

      const heapKiB = (heap() - before) / circuitCount / 1024;

      for (let index = 0; index < samples; index++) {
        const changes = [issue(0, index % 2 === 0 ? "done" : "open")];
        const start = performance.now();

        yield* host.transaction(
          Effect.gen(function* () {
            for (const circuit of circuits) yield* circuit.apply(changes);
          }),
        );

        applyMs.push(performance.now() - start);
      }

      const medianApply = median(applyMs);

      return {
        mode,
        circuits: circuitCount,
        seedMsPerCircuit: +median(seedMs).toFixed(3),
        applyMsTotal: +medianApply.toFixed(3),
        applyMsPerCircuit: +(medianApply / circuitCount).toFixed(3),
        heapKiBPerCircuit: +heapKiB.toFixed(1),
      };
    }),
  );

// oxlint-disable effecttsgo/prefer-schema-over-json -- The benchmark writes known JSON records to stdout.
process.stdout.write(
  `${JSON.stringify({ projects: projectCount, issues: issueCount, samples, bun: Bun.version })}\n`,
);

const results = await Effect.runPromise(
  Effect.gen(function* () {
    yield* warmup(filtered);
    yield* warmup(unfiltered);

    return [
      yield* measure("filtered", 1),
      yield* measure("unfiltered", 1),
      yield* measure("filtered", 20),
      yield* measure("unfiltered", 20),
    ];
  }),
);

for (const result of results) process.stdout.write(`${JSON.stringify(result)}\n`);
