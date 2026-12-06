// Adapt recorded source scenarios to replay, preserving their commit and table assertions.
import { Streamsy, type Frontier } from "@streamsy/core";
import { Array, Deferred, Effect, Exit, Schema } from "effect";
import { Sync } from "../../src/index.ts";
import type { CommitDiagnostics as Commit, Instrumentation } from "../../src/engine.ts";
import { pageViews, Workspaces } from "./schema.ts";
import { IssueRejected } from "./server.ts";
import { Recorded, type Change } from "./recorded.ts";
import { observeEngine } from "./observe.ts";

export const page = Sync.query({
  name: "page",
  args: { workspaceId: Schema.String },
  views: pageViews,
});

export const streams = Streamsy.group(Workspaces);

export type Rows = typeof page extends Sync.Query<infer _A, infer B> ? B : never;

export interface Committed {
  readonly offset: string;
  readonly rows: Rows;
  readonly seq: number;
  readonly at: number;
  readonly pending: ReadonlyArray<string>;
  readonly skipped: ReadonlyArray<string>;
  readonly cause: string;
  readonly written: number;
  /** Frontier rows without the implicit own-stream entry. */
  readonly frontier: ReadonlyMap<string, string>;
}

export const makeEngineSource = Effect.fn("SyncTest.makeEngineSource")(function* (
  workspaceId: string,
  options?: {
    readonly onCommit?: (committed: Committed) => void;
    /** Wrap the replica follower, for the read-model bench's timing marks. */
    readonly follow?: Instrumentation["follow"];
  },
) {
  const params = { workspaceId };
  const id = Workspaces.address(params).id;
  let entry: { rows: () => Rows } | undefined;
  let current: Committed;

  const frontierOf = (): ReadonlyMap<string, string> => {
    const frontier = new Map(engine.frontierOf(params));
    frontier.delete(id);

    return frontier;
  };

  const engine = yield* observeEngine(
    { streams },
    {
      onCommit: (commit: Commit) => {
        if (entry === undefined) return;

        current = {
          ...commit,
          offset: commit.offsets[id]!,
          rows: entry.rows(),
          frontier: frontierOf(),
        };
        options?.onCommit?.(current);
      },
      follow: options?.follow,
    },
  );

  entry = yield* engine.watch(page, params);
  current = {
    offset: engine.inspect(params).offset,
    rows: entry.rows(),
    seq: engine.latest()?.seq ?? 0,
    at: performance.now(),
    pending: [],
    skipped: [],
    cause: "open",
    written: 0,
    frontier: frontierOf(),
  };

  const latest = { get: () => current };

  const until = (done: (c: Committed) => boolean) =>
    Effect.gen(function* () {
      while (!done(current))
        yield* engine.until((commit) => commit.seq > current.seq || done(current));

      yield* engine.settled;

      return current;
    });

  const controls = new Map<
    string,
    {
      readonly control: Deferred.Deferred<Frontier.Token, IssueRejected>;
      readonly settled: Effect.Effect<void, IssueRejected | Sync.MutateError>;
    }
  >();

  const stats = {
    transitions: engine.stats.transitions,
    get cycles() {
      return engine.stats.circuitRuns;
    },
    misaligned: 0,
    get localEvents() {
      return Array.reduce(engine.stats.transitions, 0, (count, stat) => count + stat.written);
    },
  };

  return {
    engine,
    latest,
    stats,
    until,
    apply: (txid: string, changes: ReadonlyArray<Change>) =>
      Effect.gen(function* () {
        const control = yield* Deferred.make<Frontier.Token, IssueRejected>();
        const started = yield* engine.start(Recorded, { workspaceId, changes, control }, txid);
        controls.set(txid, { control, settled: started.settled });
      }),
    accepted: (txid: string, token: Frontier.Token) =>
      Effect.gen(function* () {
        const c = controls.get(txid)!;
        yield* Deferred.succeed(c.control, token);
        yield* c.settled;
        controls.delete(txid);

        return yield* until((state) => !state.pending.includes(txid));
      }),
    reject: (txid: string) =>
      Effect.gen(function* () {
        const c = controls.get(txid)!;
        yield* Deferred.fail(c.control, new IssueRejected({ reason: "test" }));
        const exit = yield* Effect.exit(c.settled);
        controls.delete(txid);

        return Exit.isFailure(exit)
          ? undefined
          : yield* Effect.die(new Error("reject: expected the mutation to fail"));
      }),
    inspect: () => {
      const { confirmed, visible, offset: inputOffset, pending } = engine.inspect(params);

      return { confirmed, visible, inputOffset, pending, frontier: frontierOf() };
    },
  };
});
