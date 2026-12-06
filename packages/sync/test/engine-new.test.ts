// New tests for the step 0 engine (brief): early revert on a WIP limit, replay
// after another client's field change, a direct-write token on the implicit
// frontier, a mutation whose caller is interrupted after send started, and
// (extra) one mutation over two replicas with a segment for each.

import { DurableState, Frontier } from "@streamsy/core";
import {
  Array,
  Config,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Option,
  Order,
  Record,
  Scope,
  Stream,
} from "effect";
import { afterAll, beforeAll, expect, test } from "vitest";
import { Sync } from "../src/index.ts";
import type { CommitDiagnostics as Commit } from "../src/engine.ts";
import { page, streams, type Rows } from "./support/engine-source.ts";
import { observeEngine } from "./support/observe.ts";
import { type Issue, Workspaces, workspaceViews } from "./support/schema.ts";
import { IssueRejected, startServer, WIP_LIMIT } from "./support/server.ts";
import { issue, issueEntry, project, realSleep, type Server } from "./support/fixtures.ts";

const scope = Scope.makeUnsafe();

let server: Server;

const report: Record<string, object> = {};

beforeAll(() =>
  Effect.runPromise(
    Effect.tap(startServer(scope), (value) =>
      Effect.sync(() => {
        server = value;
      }),
    ),
  ),
);

afterAll(() =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Scope.close(scope, Exit.void);
      const directory = yield* Config.option(Config.String("SYNC_REPORT_DIR"));

      if (Option.isSome(directory))
        yield* Effect.promise(() =>
          Bun.write(`${directory.value}/engine-new-report.json`, JSON.stringify(report, null, 2)),
        );
    }),
  ),
);

const run = <A, E>(effect: Effect.Effect<A, E, Scope.Scope | Workspaces>) =>
  effect.pipe(
    Effect.provideService(Workspaces, server.workspaces),
    Effect.scoped,
    Effect.runPromise,
  );

const summary = (rows: Rows) => ({
  issues: Array.sort(
    Array.map(rows.visibleIssues, (i) => `${i.id}:${i.title}:${i.status}`),
    Order.String,
  ),
  statusCounts: Record.fromEntries(
    Array.map(rows.statusCounts, (r) => [`${r.projectId}/${r.status}`, r.count] as const),
  ),
});

const byKey = Order.mapInput(
  Order.String,
  (row: readonly [string, import("../src/table.ts").Row]) => row[0],
);

/** Paused replicas hold their server batches until resumed. */
const gates = new Map<string, Deferred.Deferred<void>>();

const engineFor = (
  log: Array<{ commit: Commit; rows: Record<string, ReturnType<typeof summary>> }>,
  watched: Map<string, { rows: () => Rows }>,
) =>
  observeEngine(
    { streams },
    {
      follow: (source) =>
        source.follow.pipe(
          Stream.tap(() => {
            const gate = gates.get(source.id);

            return gate === undefined ? Effect.void : Deferred.await(gate);
          }),
        ),
      onCommit: (commit) =>
        void log.push({
          commit,
          rows: Record.fromEntries(
            Array.map([...watched], ([k, e]) => [k, summary(e.rows())] as const),
          ),
        }),
    },
  );

const setup = (
  workspaceIds: ReadonlyArray<string>,
  seed: (ws: string) => Parameters<Server["append"]>[1],
) =>
  Effect.gen(function* () {
    for (const ws of workspaceIds) {
      yield* server.create(ws);
      yield* server.append(ws, seed(ws));
    }

    const log: Array<{ commit: Commit; rows: Record<string, ReturnType<typeof summary>> }> = [];
    const watched = new Map<string, { rows: () => Rows }>();
    const engine = yield* engineFor(log, watched);

    for (const ws of workspaceIds) {
      // Wait until the projection has written the seed before the replica opens.
      yield* waitFor(() =>
        Effect.map(server.workspaces.at({ workspaceId: ws }).collect(), (r) => r.items.length > 0),
      );
      const e = yield* engine.watch(page, { workspaceId: ws });
      watched.set(ws, e);
    }

    const rows = (ws: string) => summary(watched.get(ws)!.rows());

    /** Another client: an event through the server. Returns once this engine's replica has applied it. */
    let otherSeq = 0;

    const other = (ws: string, changes: Parameters<Server["write"]>[1]["changes"]) =>
      Effect.gen(function* () {
        const w = yield* server.write(ws, { txid: `other-${++otherSeq}`, changes });
        yield* waitFor(() => Effect.sync(() => engine.reached({ workspaceId: ws }, w.token)));
        yield* engine.settled;

        return w;
      });

    const converged = (ws: string) =>
      Effect.gen(function* () {
        yield* engine.settled;
        const i = engine.inspect({ workspaceId: ws });
        expect(i.pending).toEqual([]);
        expect(Array.sort([...i.visible], byKey)).toEqual(Array.sort([...i.confirmed], byKey));

        const oracle = yield* workspaceViews
          .open({ workspaceId: ws })
          .pipe(Effect.provideService(Workspaces, server.workspaces));

        yield* oracle.caughtUp;
        expect(rows(ws)).toEqual(summary((yield* oracle.snapshot).rows));
      });

    return { engine, log, rows, other, converged };
  });

const waitFor = <E>(check: () => Effect.Effect<boolean, E>, ms = 5000) =>
  Effect.gen(function* () {
    while (!(yield* check())) yield* Effect.yieldNow;
  }).pipe(Effect.timeout(ms));

const lastWhere = <A>(xs: ReadonlyArray<A>, f: (a: A) => boolean) =>
  Option.getOrUndefined(Array.findLast(xs, f));

const seedOf = (issues: ReadonlyArray<Issue>) => () =>
  [project("p1"), ...Array.map(issues, (i) => issueEntry(i, "seed"))] as const;

/** Move an issue to in_progress, predicting the server's WIP limit. Send waits for the test. */
const StartIssue: Sync.Mutation<
  {
    readonly workspaceId: string;
    readonly id: string;
    readonly control: Deferred.Deferred<Frontier.Token, IssueRejected>;
  },
  IssueRejected
> = {
  name: "start-issue",
  error: IssueRejected,
  optimistic: (tx, { workspaceId, id }) => {
    const ws = tx.at(Workspaces, { workspaceId });
    const it = ws.issue.get(id);

    if (it === undefined) return;

    const doing = Array.filter(
      ws.issue.list(),
      (i) => i.projectId === it.projectId && i.status === "in_progress" && i.id !== id,
    );

    if (doing.length >= WIP_LIMIT) return; // predicts a refusal: write nothing
    ws.issue.update(id, { status: "in_progress" });
  },
  send: ({ control }) => Deferred.await(control),
};

test("16: replay reverts early when another client takes the last WIP slot", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup(
        ["n16"],
        seedOf([
          issue("i1", "p1"),
          issue("d1", "p1", "in_progress"),
          issue("d2", "p1", "in_progress"),
          issue("o1", "p1"),
        ]),
      );

      const control = yield* Deferred.make<Frontier.Token, IssueRejected>();
      const started = yield* s.engine.start(StartIssue, { workspaceId: "n16", id: "i1", control });
      expect(s.rows("n16").statusCounts["p1/in_progress"]).toBe(3);
      expect(s.rows("n16").issues).toContain("i1:i1:in_progress");
      const from = s.log.length;
      // Another client moves o1 into the last slot. The server accepts theirs (2 confirmed in progress).
      yield* s.other("n16", [
        { op: "update", type: "issue", key: "o1", patch: { status: "in_progress" } },
      ]);
      const step = lastWhere(s.engine.stats.transitions, (t) => t.server > 0)!;
      // The replay saw 3 others in progress and wrote nothing: i1 reverts in the same transition.
      expect(step).toMatchObject({ server: 1, replayed: 1, written: 2, compensating: 1 });
      expect(s.rows("n16").issues).toContain("i1:i1:open");
      expect(s.rows("n16").issues).toContain("o1:o1:in_progress");
      expect(s.rows("n16").statusCounts["p1/in_progress"]).toBe(3);
      // No commit after the apply ever showed 4 in progress.
      expect(
        Array.every(s.log.slice(from), (c) => c.rows.n16!.statusCounts["p1/in_progress"] === 3),
      ).toBe(true);
      // The tx is still pending (skipped is not a refusal). The server's answer ends it.
      expect(Array.map((yield* s.engine.status).pending, (p) => p.txid)).toEqual([started.txid]);
      yield* Deferred.fail(control, new IssueRejected({ reason: "WIP limit" }));
      const exit = yield* Effect.exit(started.settled);
      expect(Exit.isFailure(exit)).toBe(true);
      expect(
        lastWhere(s.engine.stats.transitions, (t) => t.cause.startsWith("reject"))!.written,
      ).toBe(0);
      yield* s.converged("n16");
      report["16-wip-revert"] = {
        step,
        commits: Array.map(s.log.slice(from), (c) => ({
          cause: c.commit.cause,
          doing: c.rows.n16!.statusCounts["p1/in_progress"],
        })),
      };
    }),
  ));

/** Rename by field patch. Send appends our event and answers its token. */
const RenameIssue: Sync.Mutation<
  {
    readonly workspaceId: string;
    readonly id: string;
    readonly title: string;
    readonly gate?: Deferred.Deferred<void>;
    readonly began?: Deferred.Deferred<void>;
  },
  IssueRejected
> = {
  name: "rename-issue",
  error: IssueRejected,
  optimistic: (tx, { workspaceId, id, title }) =>
    tx.at(Workspaces, { workspaceId }).issue.update(id, { title }),
  send: ({ workspaceId, id, title, gate, began }, { txid }) =>
    Effect.gen(function* () {
      if (began !== undefined) yield* Deferred.succeed(began, undefined);

      if (gate !== undefined) yield* Deferred.await(gate);

      const w = yield* server.write(workspaceId, {
        txid,
        changes: [{ op: "update", type: "issue", key: id, patch: { title } }],
      });

      return w.token;
    }),
};

test("17: replay after another client's field change keeps their field and our patch", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup(["n17"], seedOf([issue("i1", "p1"), issue("i2", "p1")]));
      const gate = yield* Deferred.make<void>();

      const started = yield* s.engine.start(RenameIssue, {
        workspaceId: "n17",
        id: "i1",
        title: "mine",
        gate,
      });

      expect(s.rows("n17").issues).toContain("i1:mine:open");
      yield* s.other("n17", [
        { op: "update", type: "issue", key: "i1", patch: { status: "done" } },
      ]);
      const step = lastWhere(s.engine.stats.transitions, (t) => t.server > 0)!;
      // The confirmed row changed under the pending tx: the replay patched title over status done.
      expect(step).toMatchObject({ server: 1, replayed: 1, written: 1, compensating: 0 });
      expect(s.rows("n17").issues).toContain("i1:mine:done");
      expect(s.rows("n17").statusCounts).toEqual({ "p1/done": 1, "p1/open": 1 });
      yield* Deferred.succeed(gate, undefined);
      yield* started.settled;
      // The server's row equals the visible row: the confirmation writes nothing.
      const confirm = lastWhere(s.engine.stats.transitions, (t) => t.confirmed > 0)!;
      expect(confirm.written).toBe(0);
      expect(s.rows("n17").issues).toContain("i1:mine:done");
      yield* s.converged("n17");
      report["17-field-change"] = { step, confirm };
    }),
  ));

/** A server that appends State changes straight to the stream the client reads, and answers its offset. */
const DirectRename: Sync.Mutation<
  { readonly workspaceId: string; readonly id: string; readonly title: string },
  IssueRejected
> = {
  name: "direct-rename",
  error: IssueRejected,
  optimistic: (tx, { workspaceId, id, title }) =>
    tx.at(Workspaces, { workspaceId }).issue.update(id, { title }),
  send: ({ workspaceId, id, title }, { txid }) =>
    Effect.gen(function* () {
      yield* realSleep(5);
      const row = { ...issue(id, "p1"), title };
      const address = Workspaces.address({ workspaceId });

      const entries = DurableState.changes(address, [
        DurableState.upsert("issue", row, { headers: { txid } }),
      ]);

      const appended = yield* server.workspaces
        .at({ workspaceId })
        .append(entries)
        .pipe(Effect.orDie);

      // The token names the State stream itself: the implicit frontier entry confirms it.
      return Frontier.token(address, appended);
    }),
};

test("18: a direct-write token is confirmed by the implicit own-stream frontier entry", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup(["n18"], seedOf([issue("i1", "p1")]));
      const id = Workspaces.address({ workspaceId: "n18" }).id;
      const frontierRowsBefore = [...s.engine.frontierOf({ workspaceId: "n18" }).keys()];

      const started = yield* s.engine.start(DirectRename, {
        workspaceId: "n18",
        id: "i1",
        title: "direct",
      });

      expect(s.rows("n18").issues).toContain("i1:direct:open");
      yield* started.settled;
      const confirm = lastWhere(s.engine.stats.transitions, (t) => t.confirmed > 0)!;
      expect(confirm.written).toBe(0);
      // No frontier row names the State stream: the confirmation came from the replica's own offset.
      const i = s.engine.inspect({ workspaceId: "n18" });
      expect(i.frontier.get(id)).toBe(i.offset);
      expect(
        Array.every(
          Array.filter(frontierRowsBefore, (k) => k !== id),
          (k) => k.startsWith("events/"),
        ),
      ).toBe(true);
      yield* s.converged("n18");
      report["18-direct-write"] = { confirm, frontier: [...i.frontier] };
    }),
  ));

test("19: interrupting the caller after send started does not cancel the write or remove its rows", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup(["n19"], seedOf([issue("i1", "p1")]));
      const gate = yield* Deferred.make<void>();
      const began = yield* Deferred.make<void>();

      const caller = yield* s.engine
        .mutate(RenameIssue, { workspaceId: "n19", id: "i1", title: "kept", gate, began })
        .pipe(Effect.forkChild);

      yield* Deferred.await(began); // send has started: the request is out
      expect(s.rows("n19").issues).toContain("i1:kept:open");
      // The component unmounts: Effect UI interrupts the Command.
      yield* Fiber.interrupt(caller);
      const callerExit = yield* Fiber.await(caller);
      expect(Exit.isFailure(callerExit) && Exit.hasInterrupts(callerExit)).toBe(true);
      yield* s.engine.settled;
      expect((yield* s.engine.status).pending).toMatchObject([{ state: "sending" }]);
      expect(s.rows("n19").issues).toContain("i1:kept:open");
      const from = s.log.length;
      // The request was already out: the server accepts it.
      yield* Deferred.succeed(gate, undefined);
      yield* waitFor(() => Effect.map(s.engine.status, (status) => status.pending.length === 0));
      expect(
        Array.every(s.log.slice(from), (c) => c.rows.n19!.issues.includes("i1:kept:open")),
      ).toBe(true);
      expect(lastWhere(s.engine.stats.transitions, (t) => t.confirmed > 0)!.written).toBe(0);
      yield* s.converged("n19");
      report["19-interrupted"] = {
        commitsAfterInterrupt: Array.map(s.log.slice(from), (c) => c.commit.cause),
      };
    }),
  ));

/** One mutation that writes two workspaces. Each replica holds its own segment. */
const RenameBoth: Sync.Mutation<
  { readonly a: string; readonly b: string; readonly title: string },
  IssueRejected
> = {
  name: "rename-both",
  error: IssueRejected,
  optimistic: (tx, { a, b, title }) => {
    tx.at(Workspaces, { workspaceId: a }).issue.update("i1", { title });
    tx.at(Workspaces, { workspaceId: b }).issue.update("i1", { title });
  },
  send: ({ a, b, title }, { txid }) =>
    Effect.gen(function* () {
      const change = [{ op: "update" as const, type: "issue", key: "i1", patch: { title } }];
      const wa = yield* server.write(a, { txid, changes: change });
      const wb = yield* server.write(b, { txid, changes: change });

      return [wa.token, wb.token];
    }),
};

test("20 (extra): a mutation over two replicas keeps both segments until both tokens are reached, then drops both", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup(["n20a", "n20b"], seedOf([issue("i1", "p1")]));
      const gate = yield* Deferred.make<void>();
      const bId = Workspaces.address({ workspaceId: "n20b" }).id;
      gates.set(bId, gate);
      const started = yield* s.engine.start(RenameBoth, { a: "n20a", b: "n20b", title: "both" });
      expect(s.rows("n20a").issues).toContain("i1:both:open");
      expect(s.rows("n20b").issues).toContain("i1:both:open");
      // a has its change and reached its own token. b's token is not reached anywhere yet, so the
      // transaction is not confirmable and a keeps its segment.
      yield* waitFor(() =>
        Effect.sync(
          () =>
            s.engine.inspect({ workspaceId: "n20a" }).confirmed.get("issue\u0000i1")?.["title"] ===
            "both",
        ),
      );
      yield* s.engine.settled;
      expect(s.engine.segments(started.txid)?.size).toBe(0);
      const a = s.engine.inspect({ workspaceId: "n20a" });
      const b = s.engine.inspect({ workspaceId: "n20b" });
      // The overlay row masks an identical confirmed row on a.
      expect(a.overlay.size).toBe(1);
      expect(Array.sort([...a.visible], byKey)).toEqual(Array.sort([...a.confirmed], byKey));
      expect(b.overlay.size).toBe(1);
      expect(s.rows("n20a").issues).toContain("i1:both:open");
      expect(s.rows("n20b").issues).toContain("i1:both:open");
      const from = s.log.length;
      gates.delete(bId);
      yield* Deferred.succeed(gate, undefined);
      yield* started.settled;
      expect(
        Array.every(
          s.log.slice(from),
          (c) =>
            c.rows.n20a!.issues.includes("i1:both:open") &&
            c.rows.n20b!.issues.includes("i1:both:open"),
        ),
      ).toBe(true);
      // Both segments drop in the transition that reaches b's token.
      const drops = Array.filter(s.engine.stats.transitions, (t) => t.segmentsDropped > 0);
      expect(Array.map(drops, (t) => [t.segmentsDropped, t.confirmed])).toEqual([[2, 1]]);
      yield* s.converged("n20a");
      yield* s.converged("n20b");
      report["20-two-replicas"] = {
        segments: Array.map(
          Array.filter(s.engine.stats.transitions, (t) => t.segmentsDropped > 0),
          (t) => ({
            cause: t.cause,
            segmentsDropped: t.segmentsDropped,
            confirmed: t.confirmed,
          }),
        ),
      };
    }),
  ));
