import { DurableState, Offset, type Frontier } from "@streamsy/core";
import {
  Array,
  Deferred,
  Effect,
  Exit,
  Option,
  Order,
  Record,
  Scope,
  Schema,
  Stream,
} from "effect";
import { Sync } from "../src/index.ts";
import type { TransitionStat } from "../src/engine.ts";
import { streams } from "../test/support/engine-source.ts";
import { issue, issueEntry, project, type Server } from "../test/support/fixtures.ts";
import { observeEngine } from "../test/support/observe.ts";
import { Recorded } from "../test/support/recorded.ts";
import { boardViews, Workspaces } from "../test/support/schema.ts";
import { IssueRejected, startServer } from "../test/support/server.ts";

const projectCount = 20;

const samples = 20;

const Board = Sync.query({
  name: "board",
  args: { ...Workspaces.paramCodecs, projectId: Schema.String },
  views: boardViews,
});

const median = (values: ReadonlyArray<number>) => {
  if (values.length === 0) return null;

  const sorted = Array.sort(values, Order.Number);
  const middle = Math.floor(sorted.length / 2);

  const value =
    sorted.length % 2 === 0 ? (sorted[middle - 1]! + sorted[middle]!) / 2 : sorted[middle]!;

  return +value.toFixed(3);
};

const heap = () => {
  Bun.gc(true);

  return process.memoryUsage().heapUsed;
};

const timed = <A, E>(effect: Effect.Effect<A, E>) =>
  Effect.gen(function* () {
    const start = performance.now();
    const value = yield* effect;

    return { value, wall: performance.now() - start };
  });

const seed = Effect.fn("SyncBench.seed")(function* (
  server: Server,
  params: { workspaceId: string },
  rows: number,
) {
  const { workspaceId } = params;
  yield* server.create(workspaceId);
  const projects = Array.makeBy(projectCount, (index) => project(`p${index}`));
  let last = yield* server.append(workspaceId, [projects[0], ...projects.slice(1)]);

  for (let start = 0; start < rows; start += 500) {
    const entries = Array.makeBy(Math.min(500, rows - start), (index) => {
      const row = start + index;

      return issueEntry(issue(`b${row}`, `p${row % projectCount}`), "seed");
    });

    last = yield* server.append(workspaceId, [entries[0], ...entries.slice(1)]);
  }

  const { token } = last;

  const caughtUp = yield* server.workspaces
    .at(params)
    .follow()
    .pipe(
      Stream.filter((batch) =>
        Array.some(
          batch.items,
          (change) =>
            DurableState.isUpsert(change) &&
            change.type === "frontier" &&
            change.key === token.stream &&
            Offset.compare(change.value.offset, token.offset) >= 0,
        ),
      ),
      Stream.runHead,
    );

  return Option.getOrThrow(caughtUp).offset;
});

const describe = (stats: readonly TransitionStat[]) => ({
  ms: median(Array.map(stats, (step) => step.ms)),
  circuitMs: median(Array.map(stats, (step) => step.circuitMs)),
  replayMs: median(Array.map(stats, (step) => step.replayMs)),
  circuitsRun: median(Array.map(stats, (step) => step.circuitsRun)),
  samples: stats.length,
});

const trace = (records: ReadonlyArray<{ wall: number; step: TransitionStat }>) => ({
  wallMs: median(Array.map(records, (r) => r.wall)),
  lockWaitMs: median(Array.map(records, (r) => r.step.lockMs)),
  transitionMs: median(Array.map(records, (r) => r.step.ms)),
  replayMs: median(Array.map(records, (r) => r.step.replayMs)),
  differenceMs: median(Array.map(records, (r) => r.step.differenceMs)),
  circuitMs: median(Array.map(records, (r) => r.step.circuitMs)),
  publishMs: median(Array.map(records, (r) => r.step.publishMs)),
  remainderMs: median(
    Array.map(records, ({ wall, step }) => wall - step.lockMs - step.ms - step.publishMs),
  ),
});

const measure = Effect.fn("SyncBench.measure")(function* (
  server: Server,
  rows: number,
  entries: number,
) {
  const workspaceId = `circuits-${rows}-${entries}`;
  const params = { workspaceId };
  const address = Workspaces.address(params);
  const tail = yield* seed(server, params, rows);

  let replicaReadyAt = 0;

  const engine = yield* observeEngine(
    { streams },
    {
      onCommit: (commit) => {
        if (replicaReadyAt === 0 && commit.offsets[address.id] === tail)
          replicaReadyAt = performance.now();
      },
    },
  ).pipe(Effect.provideService(Workspaces, server.workspaces));

  const startedAt = performance.now();
  const warmScope = yield* Scope.make();

  const warm = yield* engine
    .entry(Board, { workspaceId, projectId: "no-project" })
    .pipe(Scope.provide(warmScope));

  yield* Stream.runHead(warm.results);
  const catchUpMs = replicaReadyAt - startedAt;
  const before = heap();
  const first = yield* engine.watch(Board, { workspaceId, projectId: "p0" });
  const boards = [first];

  for (let index = 1; index < entries; index++)
    boards.push(yield* engine.watch(Board, { workspaceId, projectId: `p${index}` }));

  yield* Scope.close(warmScope, Exit.void);
  yield* Stream.runDrain(warm.results);
  const after = heap();
  const heapKiBPerCircuit = +((after - before) / entries / 1024).toFixed(1);
  const seeds = engine.stats.seeds.slice(1);
  const seedMs = Array.map(seeds, (sample) => sample.ms);

  if (Array.some(boards, (board) => board.rows().board.length !== rows / projectCount))
    return yield* Effect.die(new Error("Unexpected seed size"));

  const reached = (token: Frontier.Token) =>
    engine.until(() => engine.reached(params, token)).pipe(Effect.andThen(engine.settled));

  const waitForOffset = (offset: string) =>
    engine
      .until((commit) => Offset.compare(commit.offsets[address.id] ?? "-1", offset) >= 0)
      .pipe(Effect.andThen(engine.settled));

  const readDuringReplay = (mode: "list" | "key") =>
    Effect.gen(function* () {
      const from = engine.stats.transitions.length;
      const response = yield* Deferred.make<Frontier.Token, IssueRejected>();

      const mutation = Sync.mutation({
        name: mode,
        error: IssueRejected,
        optimistic: (tx) => {
          const table = tx.at(Workspaces, params).issue;

          if (mode === "list") table.list();
          else table.get("b0");

          table.update("b0", { title: "optimistic" });
        },
        send: () => Deferred.await(response),
      });

      const pending = yield* engine.start(mutation, {});

      for (let index = 0; index < samples; index++) {
        const row = { ...issue("b1", "p1"), title: `${mode}-${index}` };

        const appended = yield* server.workspaces
          .at(params)
          .append(DurableState.changes(address, [issueEntry(row, "bench")]));

        yield* waitForOffset(appended.offset);
      }

      yield* Deferred.fail(response, new IssueRejected({ reason: "bench" }));
      yield* Effect.exit(pending.settled);

      return describe(
        Array.filter(
          engine.stats.transitions.slice(from),
          (step) => step.cause === "server" && step.replayed > 0,
        ),
      );
    });

  const reads =
    rows === 10_000 && entries === projectCount
      ? { key: yield* readDuringReplay("key"), list: yield* readDuringReplay("list") }
      : undefined;

  const firstScope = yield* Scope.make();

  const firstEntry = yield* engine
    .entry(Board, { workspaceId, projectId: "p0" })
    .pipe(Scope.provide(firstScope));

  const start = engine.stats.transitions.length;
  const applyTrace: Array<{ wall: number; step: TransitionStat }> = [];

  const wall = {
    apply: Array.empty<number>(),
    ownEcho: Array.empty<number>(),
    otherIn: Array.empty<number>(),
    otherOut: Array.empty<number>(),
    refuse: Array.empty<number>(),
  };

  for (let index = 0; index < samples; index++) {
    const row = issue(`n${index}`, "p0");
    const txid = `apply-${index}`;
    const control = yield* Deferred.make<Frontier.Token, IssueRejected>();

    const apply = yield* timed(
      Effect.gen(function* () {
        const pending = yield* engine.start(
          Recorded,
          {
            workspaceId,
            changes: [{ op: "upsert", type: "issue", value: row }],
            control,
          },
          txid,
        );

        const result = Option.getOrThrow(yield* firstEntry.current);

        if (!result.pending) return yield* Effect.die(new Error("Apply did not publish"));

        return pending;
      }),
    );

    wall.apply.push(apply.wall);

    const step = Option.getOrThrow(
      Array.findLast(engine.stats.transitions, (stat) => stat.cause === `apply ${txid}`),
    );

    applyTrace.push({ step, wall: apply.wall });

    const echoed = yield* timed(
      Effect.gen(function* () {
        const reply = yield* server.write(workspaceId, {
          txid,
          changes: [{ op: "upsert", type: "issue", value: row }],
        });

        yield* Deferred.succeed(control, reply.token);
        yield* apply.value.settled;
      }),
    );

    wall.ownEcho.push(echoed.wall);

    for (const [projectId, observations] of [
      ["p0", wall.otherIn],
      [`p${projectCount - 1}`, wall.otherOut],
    ] as const) {
      const other = yield* timed(
        Effect.gen(function* () {
          const id = `other-${projectId}-${index}`;

          const reply = yield* server.write(workspaceId, {
            txid: id,
            changes: [{ op: "upsert", type: "issue", value: issue(id, projectId) }],
          });

          yield* reached(reply.token);
        }),
      );

      observations.push(other.wall);
    }

    const refusal = yield* Deferred.make<Frontier.Token, IssueRejected>();

    const pending = yield* engine.start(Recorded, {
      workspaceId,
      changes: [
        { op: "update", type: "issue", key: `b${index * projectCount}`, patch: { status: "done" } },
      ],
      control: refusal,
    });

    const refused = yield* timed(
      Effect.gen(function* () {
        yield* Deferred.fail(refusal, new IssueRejected({ reason: "bench" }));
        yield* Effect.exit(pending.settled);
      }),
    );

    wall.refuse.push(refused.wall);
  }

  yield* Scope.close(firstScope, Exit.void);
  const transitions = engine.stats.transitions.slice(start);

  return {
    rows,
    entries,
    catchUpMs: +catchUpMs.toFixed(3),
    seedMs: Array.map(seedMs, (value) => +value.toFixed(3)),
    seedMsMedian: median(seedMs),
    seedRowsGiven: seeds[0]?.rows,
    heapKiBPerCircuit,
    wallMs: Record.map(wall, median),
    engine: {
      apply: describe(Array.map(applyTrace, ({ step }) => step)),
      ownEcho: describe(
        Array.filter(
          transitions,
          (step) => step.cause === "server" && step.server > 0 && step.written === 0,
        ),
      ),
      otherWrite: describe(
        Array.filter(transitions, (step) => step.cause === "server" && step.written > 0),
      ),
      refuse: describe(Array.filter(transitions, (step) => step.cause.startsWith("reject "))),
    },
    reads,
    applyTrace: rows === 10_000 ? trace(applyTrace) : undefined,
  };
});

const results = await Effect.runPromise(
  Effect.scoped(
    Effect.gen(function* () {
      const scope = yield* Scope.Scope;
      const server = yield* startServer(scope);
      const reports: Array<Effect.Success<ReturnType<typeof measure>>> = [];

      for (const rows of [1_000, 10_000])
        for (const entries of [1, 5, 20])
          reports.push(yield* Effect.scoped(measure(server, rows, entries)));

      return reports;
    }),
  ),
);

// oxlint-disable effecttsgo/prefer-schema-over-json -- The executable benchmark emits measurement JSON.
process.stdout.write(`${JSON.stringify({ bun: Bun.version, projectCount, samples })}\n`);

for (const result of results) process.stdout.write(`${JSON.stringify(result)}\n`);
