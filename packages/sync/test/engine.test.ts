import { DurableState, type Frontier } from "@streamsy/core";
import { Array, Config, Effect, Exit, Option, Order, Record, Scope } from "effect";
import { afterAll, beforeAll, expect, test } from "vitest";
import { Offset } from "@streamsy/core";
import { type Change, Optimistic } from "./support/recorded.ts";
import { type Committed, makeEngineSource } from "./support/engine-source.ts";
import { projectionStats } from "./support/projection.ts";
import { type Issue, Workspaces, workspaceViews } from "./support/schema.ts";
import { startServer } from "./support/server.ts";
import { issue, issueEntry, project, type Server } from "./support/fixtures.ts";

// The baseline's 15 source tests (1 to 14, with 11 at two sizes) ported to the
// step 0 sync engine through engine-source.ts. Edits to expectations are
// marked "engine:".
//
// Source-level scenarios: no UI. The test plays the API: it appends an event
// with or without the client's txid, or calls reject. The projection decides
// what the event does to the rows, and writes the frontier row the client
// confirms by.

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
          Bun.write(`${directory.value}/engine-report.json`, JSON.stringify(report, null, 2)),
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

type Rows = Committed["rows"];

const reachedIn = (frontier: ReadonlyMap<string, string>, token: Frontier.Token) => {
  const at = frontier.get(token.stream);

  return at !== undefined && Offset.compare(at, token.offset) >= 0;
};

const summary = (rows: Rows) => ({
  issues: Array.sort(
    Array.map(
      rows.visibleIssues,
      (i) => `${i.id}:${i.title}:${i.status}${i.updatedBy === undefined ? "" : `:${i.updatedBy}`}`,
    ),
    Order.String,
  ),
  joined: Array.every(rows.visibleIssues, (i) => i.project.id === i.projectId),
  countByProject: Record.fromEntries(
    Array.map(rows.issueCountByProject, (r) => [r.projectId, r.count] as const),
  ),
  statusCounts: Record.fromEntries(
    Array.map(rows.statusCounts, (r) => [`${r.projectId}/${r.status}`, r.count] as const),
  ),
  comments: Array.sort(
    Array.map(rows.commentsOn, (c) => c.id),
    Order.String,
  ),
});

const byKey = Order.mapInput(
  Order.String,
  (row: readonly [string, import("../src/table.ts").Row]) => row[0],
);

const med = (xs: number[]) => +Array.sort(xs, Order.Number)[Math.floor(xs.length / 2)]!.toFixed(2);

const time = <A, E>(effect: Effect.Effect<A, E>) =>
  Effect.gen(function* () {
    const start = performance.now();
    yield* effect;

    return performance.now() - start;
  });

const setup = (workspaceId: string) =>
  Effect.gen(function* () {
    yield* server.create(workspaceId);

    const seeded = yield* server.append(workspaceId, [
      project("p1"),
      issueEntry(issue("i1", "p1"), "seed"),
      issueEntry(issue("i2", "p1", "in_progress"), "seed"),
    ]);

    const log: Array<
      {
        cause: string;
        pending: ReadonlyArray<string>;
        skipped: ReadonlyArray<string>;
        written: number;
      } & ReturnType<typeof summary>
    > = [];

    const source = yield* makeEngineSource(workspaceId, {
      onCommit: (c) => {
        log.push({
          cause: c.cause,
          pending: c.pending,
          skipped: c.skipped,
          written: c.written,
          ...summary(c.rows),
        });
      },
    });

    const baseline = yield* workspaceViews.open({ workspaceId });
    const first = yield* source.until((c) => reachedIn(c.frontier, seeded.token));

    /** Another client, or the API appending our write when `txid` is ours. Returns once the frontier passes the event. */
    const serverWrite = (_txid: string, entries: Parameters<Server["append"]>[1]) =>
      Effect.gen(function* () {
        const appended = yield* server.append(workspaceId, entries);

        return yield* source.until((c) => reachedIn(c.frontier, appended.token));
      });

    /** Our write as the API handles it: append the event, then pass the token to the source. */
    const acceptWrite = (txid: string, changes: ReadonlyArray<Change>) =>
      Effect.gen(function* () {
        const written = yield* server.write(workspaceId, { txid, changes });

        return yield* source.accepted(txid, written.token);
      });

    /** Items on the server's State stream that carry `txid`. */
    const itemsWith = (txid: string) =>
      server.workspaces
        .at({ workspaceId })
        .collect()
        .pipe(
          Effect.map(
            (r) =>
              Array.filter(r.items, (i) => DurableState.isChange(i) && i.headers.txid === txid)
                .length,
          ),
        );

    const now = () => source.latest.get();

    /** Nothing pending: the visible rows equal the confirmed rows, and the views equal a View.live on the server stream. */
    const converged = Effect.gen(function* () {
      yield* baseline.caughtUp;
      const state = source.inspect();
      expect(state.pending).toEqual([]);
      expect(Array.sort([...state.visible], byKey)).toEqual(
        Array.sort([...state.confirmed], byKey),
      );
      expect(summary(now().rows)).toEqual(summary((yield* baseline.snapshot).rows));
    });

    return { source, log, first, serverWrite, acceptWrite, itemsWith, now, converged, workspaceId };
  });

const record = (name: string, s: Effect.Success<ReturnType<typeof setup>>) => {
  report[name] = {
    delivered: s.log,
    transitions: s.source.stats.transitions,
    cycles: s.source.stats.cycles,
    misaligned: s.source.stats.misaligned,
  };
};

const upsertIssue = (i: Issue, txid: string) =>
  DurableState.upsert("issue", i, { headers: { txid } });

const last = <A>(xs: ReadonlyArray<A>) => xs[xs.length - 1]!;

const lastWhere = <A>(xs: ReadonlyArray<A>, f: (a: A) => boolean) =>
  Option.getOrUndefined(Array.findLast(xs, f));

test("1: an optimistic insert reaches the join and both counts, and an identical confirmation writes nothing", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s1");
      expect(summary(s.first.rows).countByProject).toEqual({ p1: 2 });
      const i3 = issue("i3", "p1");
      yield* s.source.apply("t1", [Optimistic.upsert("issue", i3)]);
      const optimistic = summary(s.now().rows);
      expect(optimistic.issues).toContain("i3:i3:open");
      expect(optimistic.joined).toBe(true);
      expect(optimistic.countByProject).toEqual({ p1: 3 });
      expect(optimistic.statusCounts["p1/open"]).toBe(2);
      expect(s.now().pending).toEqual(["t1"]);
      const cycles = s.source.stats.cycles;
      const confirmedAt = yield* s.acceptWrite("t1", [{ op: "upsert", type: "issue", value: i3 }]);
      expect(confirmedAt.pending).toEqual([]);
      expect(confirmedAt.written).toBe(0);
      expect(s.source.stats.cycles).toBe(cycles); // no circuit work at confirmation
      const serverStep = lastWhere(s.source.stats.transitions, (t) => t.server > 0)!;
      expect(serverStep).toMatchObject({ server: 1, suppressed: 1, frontierRows: 1, written: 0 });
      yield* s.converged;
      record("1-insert", s);
    }),
  ));

test("2: another client's write on another key lands while ours is pending", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s2");
      yield* s.source.apply("t1", [Optimistic.upsert("issue", issue("i3", "p1"))]);
      const other = yield* s.serverWrite("other", [upsertIssue(issue("o1", "p1"), "other")]);
      expect(summary(other.rows).countByProject).toEqual({ p1: 4 });
      expect(other.pending).toEqual(["t1"]);
      yield* s.acceptWrite("t1", [{ op: "upsert", type: "issue", value: issue("i3", "p1") }]);
      yield* s.converged;

      // No delivered state after the apply drops our row or lowers the count.
      const after = s.log.slice(
        Option.getOrThrow(Array.findFirstIndex(s.log, (d) => d.cause === "apply t1")),
      );

      expect(Array.every(after, (d) => d.issues.includes("i3:i3:open"))).toBe(true);
      // Apply, the other write, then two commits for ours: the server batch and the accepted call.
      // The txid rule confirmed in the server batch alone, which gave [3, 4, 4].
      // engine: the design publishes no commit for a transition that changes no result, pending
      // list or offset. Whichever of the server batch and the answer comes second drops the tx
      // and publishes; the first publishes only when it moved the offset. So 3 or 4 commits.
      const counts = Array.map(after, (d) => d.countByProject.p1);
      expect(counts.slice(0, 2)).toEqual([3, 4]);
      expect(Array.every(counts.slice(2), (n) => n === 4)).toBe(true);
      expect(counts.length === 3 || counts.length === 4).toBe(true);
      report["2-counts"] = counts;
      record("2-other-key", s);
    }),
  ));

test("3: another client changes the same row under a pending update: the patch is applied over the new row", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s3");
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { status: "done" })]);
      expect(summary(s.now().rows).issues).toContain("i1:i1:done");

      // The other client renames i1. Its event carries status open.
      const other = yield* s.serverWrite("other", [
        upsertIssue({ ...issue("i1", "p1"), title: "renamed" }, "other"),
      ]);

      expect(summary(other.rows).issues).toContain("i1:renamed:done");
      expect(summary(other.rows).statusCounts).toEqual({ "p1/done": 1, "p1/in_progress": 1 });
      expect(last(s.source.stats.transitions)).toMatchObject({
        server: 1,
        written: 1,
        compensating: 0,
      });

      // Our event carries the patch. The projection applies it to its row.
      const done = yield* s.acceptWrite("t1", [
        { op: "update", type: "issue", key: "i1", patch: { status: "done" } },
      ]);

      expect(lastWhere(s.source.stats.transitions, (t) => t.server > 0)!.written).toBe(0);
      expect(summary(done.rows).issues).toContain("i1:renamed:done");
      yield* s.converged;
      record("3-same-row", s);
    }),
  ));

test("4: a rejection writes the compensating change back to the current confirmed row", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s4");
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { status: "in_progress" })]);
      expect(summary(s.now().rows).statusCounts).toEqual({ "p1/in_progress": 2 });
      yield* s.serverWrite("other", [
        upsertIssue({ ...issue("i1", "p1"), title: "renamed" }, "other"),
      ]);
      yield* s.source.reject("t1");
      expect(summary(s.now().rows).issues).toContain("i1:renamed:open");
      expect(summary(s.now().rows).statusCounts).toEqual({ "p1/open": 1, "p1/in_progress": 1 });
      expect(last(s.source.stats.transitions)).toMatchObject({
        server: 0,
        written: 1,
        compensating: 1,
      });
      yield* s.converged;
      record("4-reject", s);
    }),
  ));

test("5: an optimistic delete of an issue and its comment, then a rejection", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s5");
      const comment = { id: "c1", issueId: "i1", author: "a", body: "b", createdAt: "2026-01-01" };
      yield* s.serverWrite("seed-c", [
        DurableState.upsert("comment", comment, { headers: { txid: "seed-c" } }),
      ]);
      const before = summary(s.now().rows);
      yield* s.source.apply("t1", [
        Optimistic.delete("comment", "c1"),
        Optimistic.delete("issue", "i1"),
      ]);
      const deleted = summary(s.now().rows);
      expect(deleted.issues).toEqual(["i2:i2:in_progress"]);
      expect(deleted.comments).toEqual([]);
      expect(deleted.countByProject).toEqual({ p1: 1 });
      yield* s.source.reject("t1");
      expect(summary(s.now().rows)).toEqual(before);
      yield* s.converged;
      record("5-delete-reject", s);
    }),
  ));

test("6: the server confirms with a row that differs from the optimistic one", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s6");
      yield* s.source.apply("t1", [Optimistic.upsert("issue", issue("i3", "p1"))]);

      const done = yield* s.acceptWrite("t1", [
        { op: "upsert", type: "issue", value: { ...issue("i3", "p1"), updatedBy: "server" } },
      ]);

      expect(lastWhere(s.source.stats.transitions, (t) => t.server > 0)!.written).toBe(1);
      expect(summary(done.rows).issues).toContain("i3:i3:open:server");
      yield* s.converged;
      record("6-server-differs", s);
    }),
  ));

test("7: another client deletes the row under a pending update: the update is skipped, not resurrected", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s7");
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { title: "mine" })]);

      const gone = yield* s.serverWrite("other", [
        DurableState.remove("issue", "i1", { headers: { txid: "other" } }),
      ]);

      expect(summary(gone.rows).issues).toEqual(["i2:i2:in_progress"]);
      expect(gone.skipped).toEqual(["t1"]);
      expect(gone.pending).toEqual(["t1"]);
      yield* s.source.reject("t1");
      yield* s.converged;
      record("7-deleted-under-update", s);
    }),
  ));

test("8: two pending writes on one row, the first is rejected", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s8");
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { status: "done" })]);
      yield* s.source.apply("t2", [Optimistic.update("issue", "i1", { title: "second" })]);
      expect(summary(s.now().rows).issues).toContain("i1:second:done");
      yield* s.source.reject("t1");
      expect(summary(s.now().rows).issues).toContain("i1:second:open");
      yield* s.acceptWrite("t2", [
        { op: "update", type: "issue", key: "i1", patch: { title: "second" } },
      ]);
      expect(lastWhere(s.source.stats.transitions, (t) => t.server > 0)!.written).toBe(0);
      yield* s.converged;
      record("8-two-pending", s);
    }),
  ));

test("9: accepted at the event stream's tail when the server appends nothing", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s9");
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { title: "i1" })]); // same title: no visible change
      expect(s.now().written).toBe(0);
      // The server answers with the event stream's tail and appends no event (a deduplicated write).
      const done = yield* s.source.accepted("t1", yield* server.tail(s.workspaceId));
      expect(done.pending).toEqual([]);
      yield* s.converged;
      record("9-accepted-at-tail", s);
    }),
  ));

test("10: random interleaving of two clients converges", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s10");
      let seed = 42;

      const rand = (n: number) => {
        // mulberry32: an LCG's low bits repeat, which made every authority decision a refusal.
        seed = (seed + 0x6d2b79f5) | 0;
        let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;

        return ((t ^ (t >>> 14)) >>> 0) % n;
      };

      const ids = ["i1", "i2", "r1", "r2", "r3", "r4"];
      const statuses = ["open", "in_progress", "done"] as const;
      let applied = 0;
      let rejected = 0;
      let accepted = 0;
      let violations = 0;
      const ignoredBefore = projectionStats.ignored;
      const unchangedBefore = projectionStats.unchanged;
      const open: Array<{ txid: string; change: Change }> = [];

      // The projection is the authority on rows: it ignores an update or delete of a
      // missing row and a move past the WIP limit. The API refuses one write in four.
      const randomChange = (k: number): Change => {
        const id = ids[rand(ids.length)]!;
        const pick = rand(4);

        if (pick === 0)
          return Optimistic.upsert("issue", {
            ...issue(id, "p1", statuses[rand(3)]),
            title: `t${k}`,
          });

        if (pick === 1) return Optimistic.delete("issue", id);

        if (pick === 2) return Optimistic.update("issue", id, { status: statuses[rand(3)]! });

        return Optimistic.update("issue", id, { title: `t${k}` });
      };

      for (let k = 0; k < 300; k++) {
        const action = rand(3);

        if (action === 0) {
          const change = randomChange(k);
          const txid = `mine-${k}`;
          yield* s.source.apply(txid, [change]);
          open.push({ txid, change });
          applied++;
        } else if (action === 1) {
          const written = yield* server.write(s.workspaceId, {
            txid: `other-${k}`,
            changes: [randomChange(k)],
          });

          yield* s.source.until((c) => reachedIn(c.frontier, written.token));
        } else if (open.length > 0) {
          // The API handles our oldest write: in order, as one connection would deliver it.
          const { txid, change } = open.shift()!;

          if (rand(4) === 0) {
            yield* s.source.reject(txid);
            rejected++;
          } else {
            yield* s.acceptWrite(txid, [change]);
            accepted++;
          }
        }

        // Invariant at every step: the views equal a fold of the pending changes over the confirmed rows.
        const state = s.source.inspect();
        const expected = Array.filter([...state.visible.values()], (r) => "projectId" in r).length;

        if ((summary(s.now().rows).countByProject.p1 ?? 0) !== expected) violations++;
      }

      while (open.length > 0) {
        const { txid, change } = open.shift()!;
        yield* s.acceptWrite(txid, [change]);
      }

      yield* s.converged;
      const t = s.source.stats.transitions;
      report["10-random"] = {
        applied,
        accepted,
        rejected,
        violations,
        transitions: t.length,
        cycles: s.source.stats.cycles,
        misaligned: s.source.stats.misaligned,
        serverEvents: Array.reduce(t, 0, (n, x) => n + x.server),
        suppressed: Array.reduce(t, 0, (n, x) => n + x.suppressed),
        written: Array.reduce(t, 0, (n, x) => n + x.written),
        compensating: Array.reduce(t, 0, (n, x) => n + x.compensating),
        localEvents: s.source.stats.localEvents,
        frontierRows: Array.reduce(t, 0, (n, x) => n + x.frontierRows),
        confirmedByFrontier: Array.reduce(t, 0, (n, x) => n + x.confirmed),
        replayed: Array.reduce(t, 0, (n, x) => n + x.replayed),
        maxTransitionMs: +Math.max(...Array.map(t, (x) => x.ms)).toFixed(2),
        projectionIgnored: projectionStats.ignored - ignoredBefore,
        projectionUnchanged: projectionStats.unchanged - unchangedBefore,
      };
      expect(violations).toBe(0);
    }),
  ));

for (const n of [1_000, 10_000])
  test(`11: latency at ${n} rows`, { timeout: 60_000 }, () =>
    run(
      Effect.gen(function* () {
        const s = yield* setup(`bench-${n}`);

        for (let at = 0; at < n; at += 500) {
          const entries = Array.makeBy(Math.min(500, n - at), (k) =>
            issueEntry(issue(`b${at + k}`, "p1"), "seed"),
          );

          yield* s.serverWrite("seed", [entries[0], ...entries.slice(1)]);
        }

        const units0 = projectionStats.units;
        const handler0 = projectionStats.handlerMs;
        const apply: number[] = [];
        const confirm: number[] = [];
        const other: number[] = [];
        const reject: number[] = [];
        const rebase: number[] = [];
        const t0 = s.source.stats.transitions.length;

        for (let k = 0; k < 20; k++) {
          const row = issue(`n${k}`, "p1");
          apply.push(yield* time(s.source.apply(`a${k}`, [Optimistic.upsert("issue", row)])));
          confirm.push(
            yield* time(s.acceptWrite(`a${k}`, [{ op: "upsert", type: "issue", value: row }])),
          );
          other.push(
            yield* time(s.serverWrite(`o${k}`, [upsertIssue(issue(`o${k}`, "p1"), `o${k}`)])),
          );
          yield* s.source.apply(`r${k}`, [Optimistic.update("issue", `b${k}`, { status: "done" })]);
          // Another client writes the same row while our update is pending.
          rebase.push(
            yield* time(
              s.serverWrite(`x${k}`, [
                upsertIssue({ ...issue(`b${k}`, "p1"), title: "x" }, `x${k}`),
              ]),
            ),
          );
          reject.push(yield* time(s.source.reject(`r${k}`)));
        }

        yield* s.converged;

        // engine: time inside the transition (lock held), by cause, without the server's append and wake.
        const steps = s.source.stats.transitions.slice(t0);

        const by = (prefix: string, f: (x: { ms: number; circuitMs: number }) => number) =>
          med(
            Array.map(
              Array.filter(steps, (x) => x.cause.startsWith(prefix)),
              f,
            ),
          );

        report[`11-bench-${n}`] = {
          engineMs: {
            apply: by("apply", (x) => x.ms),
            server: by("server", (x) => x.ms),
            accepted: by("accepted", (x) => x.ms),
            reject: by("reject", (x) => x.ms),
          },
          engineCircuitMs: {
            apply: by("apply", (x) => x.circuitMs),
            server: by("server", (x) => x.circuitMs),
            reject: by("reject", (x) => x.circuitMs),
          },
          catchUpSeedMs: Array.map(s.source.engine.stats.seeds, (x) => +x.ms.toFixed(2)),
          applyMs: med(apply),
          identicalConfirmMs: med(confirm),
          otherWriterMs: med(other),
          sameRowUnderPendingMs: med(rebase),
          rejectMs: med(reject),
          localEvents: s.source.stats.localEvents,
          cycles: s.source.stats.cycles,
          misaligned: s.source.stats.misaligned,
          projectionUnits: projectionStats.units - units0,
          handlerMsPerUnit: +(
            (projectionStats.handlerMs - handler0) /
            (projectionStats.units - units0)
          ).toFixed(2),
        };
      }),
    ),
  );

test("12: a write that changes no row is confirmed by the frontier alone", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s12");
      // a. An update to the value the row already has.
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { title: "i1" })]);
      expect(s.now().pending).toEqual(["t1"]);
      const cycles = s.source.stats.cycles;

      const a = yield* s.acceptWrite("t1", [
        { op: "update", type: "issue", key: "i1", patch: { title: "i1" } },
      ]);

      expect(a.pending).toEqual([]);
      expect(yield* s.itemsWith("t1")).toBe(0); // no row carries the txid
      const stepA = lastWhere(s.source.stats.transitions, (t) => t.frontierRows > 0)!;
      expect(stepA).toMatchObject({ server: 0, frontierRows: 1, written: 0 });
      expect(s.source.stats.cycles).toBe(cycles);
      // b. Another client makes the same change first, under our pending write. Ours then changes no row.
      yield* s.source.apply("t2", [Optimistic.update("issue", "i2", { title: "same" })]);
      expect(summary(s.now().rows).issues).toContain("i2:same:in_progress");

      const theirs = yield* s.serverWrite("other", [
        upsertIssue({ ...issue("i2", "p1", "in_progress"), title: "same" }, "other"),
      ]);

      expect(theirs.pending).toEqual(["t2"]);
      expect(theirs.written).toBe(0);

      const b = yield* s.acceptWrite("t2", [
        { op: "update", type: "issue", key: "i2", patch: { title: "same" } },
      ]);

      expect(b.pending).toEqual([]);
      expect(yield* s.itemsWith("t2")).toBe(0);

      // The row never left "same" after the apply.
      const after = s.log.slice(
        Option.getOrThrow(Array.findFirstIndex(s.log, (d) => d.cause === "apply t2")),
      );

      expect(Array.every(after, (d) => d.issues.includes("i2:same:in_progress"))).toBe(true);
      yield* s.converged;
      record("12-no-row", s);
    }),
  ));

test("13: a write the projection ignores rolls back when the frontier passes it, with no refusal", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s13");
      // a. WIP limit enforced in the projection: the API accepts, the projection ignores.
      yield* s.serverWrite("seed-doing", [
        upsertIssue(issue("d1", "p1", "in_progress"), "seed-doing"),
        upsertIssue(issue("d2", "p1", "in_progress"), "seed-doing"),
      ]);
      expect(summary(s.now().rows).statusCounts["p1/in_progress"]).toBe(3);
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { status: "in_progress" })]);
      expect(summary(s.now().rows).statusCounts["p1/in_progress"]).toBe(4);

      const a = yield* s.acceptWrite("t1", [
        { op: "update", type: "issue", key: "i1", patch: { status: "in_progress" } },
      ]);

      expect(a.pending).toEqual([]);
      expect(summary(a.rows).issues).toContain("i1:i1:open");
      expect(summary(a.rows).statusCounts["p1/in_progress"]).toBe(3);
      expect(yield* s.itemsWith("t1")).toBe(0);
      const revert = lastWhere(s.source.stats.transitions, (t) => t.confirmed > 0)!;
      expect(revert).toMatchObject({ server: 0, written: 1, compensating: 1 });
      // b. Another client deletes the row under our pending update, before our event is projected.
      // In test 7 a refusal dropped the update. Here the API accepts and the projection ignores it.
      yield* s.source.apply("t2", [Optimistic.update("issue", "i1", { title: "mine" })]);

      const gone = yield* s.serverWrite("other", [
        DurableState.remove("issue", "i1", { headers: { txid: "other" } }),
      ]);

      expect(gone.skipped).toEqual(["t2"]);

      const b = yield* s.acceptWrite("t2", [
        { op: "update", type: "issue", key: "i1", patch: { title: "mine" } },
      ]);

      expect(b.pending).toEqual([]);
      expect(b.skipped).toEqual([]);
      expect(summary(b.rows).issues).not.toContain("i1:mine:open");
      yield* s.converged;
      record("13-ignored", s);
    }),
  ));

test("14: a reset or a snapshot on the server stream removes rows it does not name and drops pending writes", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup("s14");
      const params = { workspaceId: "s14" };

      /** A rebuild as another writer of the State stream would do it: controls and rows in one append. */
      const rebuild = (
        entries: readonly [
          DurableState.Entry<typeof Workspaces.collections>,
          ...DurableState.Entry<typeof Workspaces.collections>[],
        ],
      ) =>
        Effect.gen(function* () {
          const changes = DurableState.changes(Workspaces, entries);
          const appended = yield* server.workspaces.at(params).append(changes);

          return yield* s.source.until((c) => Offset.compare(c.offset, appended.offset) >= 0);
        });

      // a. reset. i1 is not written again. The pending update of i1 and the pending insert of i3 drop.
      yield* s.source.apply("t1", [Optimistic.update("issue", "i1", { title: "mine" })]);
      yield* s.source.apply("t2", [Optimistic.upsert("issue", issue("i3", "p1"))]);
      expect(summary(s.now().rows).issues).toEqual([
        "i1:mine:open",
        "i2:i2:in_progress",
        "i3:i3:open",
      ]);

      const a = yield* rebuild([
        DurableState.reset(),
        project("p1"),
        issueEntry(issue("i2", "p1", "in_progress"), "rebuild"),
      ]);

      expect(summary(a.rows).issues).toEqual(["i2:i2:in_progress"]);
      expect(summary(a.rows).countByProject).toEqual({ p1: 1 });
      expect(a.skipped).toEqual([]);
      // Both requests are still in flight, so both mutations wait for their answer.
      expect(a.pending).toEqual(["t1", "t2"]);
      // The reset cleared the frontier row with the other rows.
      expect(a.frontier.size).toBe(0);
      const resetStep = last(s.source.stats.transitions);
      // A compensating delete for each of i1 and i3. p1 and i2 are named again with equal rows, so they are suppressed.
      expect(resetStep).toMatchObject({ server: 2, suppressed: 2, written: 2, compensating: 2 });
      // b. snapshot. o1 arrives, then a snapshot that names only p1 and i2 removes it without a delete.
      yield* rebuild([issueEntry(issue("o1", "p1"), "other")]);
      expect(summary(s.now().rows).issues).toContain("o1:o1:open");

      const b = yield* rebuild([
        DurableState.snapshotStart(),
        project("p1"),
        issueEntry(issue("i2", "p1", "in_progress"), "rebuild"),
        DurableState.snapshotEnd(),
      ]);

      expect(summary(b.rows).issues).toEqual(["i2:i2:in_progress"]);
      yield* s.source.reject("t1");
      yield* s.source.reject("t2");
      expect(summary(s.now().rows).issues).toEqual(["i2:i2:in_progress"]);
      yield* s.converged;
      record("14-controls", s);
    }),
  ));
