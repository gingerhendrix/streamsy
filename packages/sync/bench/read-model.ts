// Test 11's measures against a switchable server read model, with a per-write timeline.
//
//   bun bench/read-model.ts --model projection|circuit|table --rows 10000 [--out file.json]
//
// One model per process, so each run starts from a fresh in-memory SQLite host. All three
// models run on that host. Test 11 itself (test/engine.test.ts) runs the table read model.
import { DurableState, Offset, type Frontier } from "@streamsy/core";
import { Array, Effect, Exit, Option, Order, Record, Schema, Scope, Stream } from "effect";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- The bench drives the same test source as test 11.
import { makeEngineSource } from "../test/support/engine-source.ts";
import { issue, issueEntry, project } from "../test/support/fixtures.ts";
import { Optimistic } from "../test/support/recorded.ts";
import {
  probe,
  projectionStats,
  resetProbe,
  startReadModelServer,
} from "../test/support/read-model.ts";
import { type Issue, Workspaces } from "../test/support/schema.ts";

const arg = (name: string, fallback: string) => {
  const i = process.argv.indexOf(`--${name}`);

  return i === -1 ? fallback : (process.argv[i + 1] ?? fallback);
};

const model = Schema.decodeUnknownSync(Schema.Literals(["projection", "circuit", "table"]))(
  arg("model", "projection"),
);

const n = Number(arg("rows", "10000"));

const out = arg("out", "");

const samples = 20;

const med = (xs: ReadonlyArray<number>) =>
  xs.length === 0 ? null : +Array.sort(xs, Order.Number)[Math.floor(xs.length / 2)]!.toFixed(2);

const upsertIssue = (i: Issue, txid: string) =>
  DurableState.upsert("issue", i, { headers: { txid } });

const reachedIn = (frontier: ReadonlyMap<string, string>, token: Frontier.Token) => {
  const at = frontier.get(token.stream);

  return at !== undefined && Offset.compare(at, token.offset) >= 0;
};

interface Span {
  readonly start: number;
  readonly end: number;
}

/** Marks taken while one server write travels to the client. */
interface Timeline {
  readonly kind: string;
  readonly start: number;
  readonly appended: number;
  readonly done: number;
  readonly received: Option.Option<number>;
  readonly handler: Option.Option<Span>;
}

/** Every probe mark inside a write's window, in ms since the write started, labelled by kind and order. */
const marksOf = (t: Timeline) => {
  const marks: Array<readonly [string, number]> = [["events.appended", t.appended]];

  const inWindow = <A extends Span>(xs: ReadonlyArray<A>) =>
    Array.filter(xs, (x) => x.start >= t.appended && x.start <= t.done);

  const spans = (name: string, xs: ReadonlyArray<Span>) => {
    for (const [k, x] of xs.entries())
      marks.push([`${name}${k + 1}.start`, x.start], [`${name}${k + 1}.end`, x.end]);
  };

  spans("tx", inWindow(probe.transactions));

  for (const [k, r] of inWindow(probe.records).entries())
    marks.push([`record${k + 1}.${r.op}.start`, r.start], [`record${k + 1}.${r.op}.end`, r.end]);

  spans("handler", Option.toArray(t.handler));
  spans("rowsAppend", inWindow(probe.rowsAppends));
  spans("stateAppend", inWindow(probe.appends));

  const progress = Array.filter(probe.units, (unit) => unit.at >= t.appended && unit.at <= t.done);

  for (const [k, unit] of progress.entries()) marks.push([`progress${k + 1}`, unit.at]);

  if (Option.isSome(t.received)) marks.push(["client.read", t.received.value]);

  marks.push(["done", t.done]);

  return Record.fromEntries(Array.map(marks, ([name, at]) => [name, at - t.start] as const));
};

/** Checkpoint record sizes in kB, for the records read and written in a write's window. */
const recordKbOf = (t: Timeline) =>
  Array.map(
    Array.filter(probe.records, (r) => r.start >= t.appended && r.start <= t.done),
    (r) => `${r.op} ${(r.bytes / 1000).toFixed(2)}`,
  );

/** Median of each mark over the writes of one kind, in time order; "m (k/n)" when a mark is missing in some. */
const markMedians = (xs: ReadonlyArray<Readonly<Record<string, number>>>) => {
  const keys = new Set(Array.flatMap(xs, (x) => Record.keys(x)));

  const medians = Array.map([...keys], (key) => {
    const values = Array.flatMap(xs, (x) => Option.toArray(Option.fromUndefinedOr(x[key])));

    return { key, median: med(values) ?? 0, count: values.length };
  });

  return Record.fromEntries(
    Array.map(
      Array.sort(
        medians,
        Order.mapInput(Order.Number, (m: { readonly median: number }) => m.median),
      ),
      ({ key, median, count }) =>
        [key, count === xs.length ? median : `${median} (${count}/${xs.length})`] as const,
    ),
  );
};

const bench = (server: Effect.Success<ReturnType<typeof startReadModelServer>>) =>
  Effect.gen(function* () {
    const workspaceId = String(n);
    yield* server.create(workspaceId);

    const seeded = yield* server.append(workspaceId, [
      project("p1"),
      issueEntry(issue("i1", "p1"), "seed"),
      issueEntry(issue("i2", "p1", "in_progress"), "seed"),
    ]);

    // The circuit creates the Workspaces stream in its first unit; wait for it before the client opens.
    while (Exit.isFailure(yield* Effect.exit(server.workspaces.at({ workspaceId }).head())))
      yield* Effect.sleep(5);

    const received: number[] = [];

    const source = yield* makeEngineSource(workspaceId, {
      follow: (replica) =>
        replica.follow.pipe(Stream.tap(() => Effect.sync(() => received.push(performance.now())))),
    });

    yield* source.until((c) => reachedIn(c.frontier, seeded.token));

    const seedStart = performance.now();

    for (let at = 0; at < n; at += 500) {
      const entries = Array.makeBy(Math.min(500, n - at), (k) =>
        issueEntry(issue(`b${at + k}`, "p1"), "seed"),
      );

      const appended = yield* server.append(workspaceId, [entries[0], ...entries.slice(1)]);
      yield* source.until((c) => reachedIn(c.frontier, appended.token));
    }

    const seedMs = performance.now() - seedStart;
    resetProbe();
    const units0 = projectionStats.units;
    const handler0 = projectionStats.handlerMs;
    const sync0 = projectionStats.syncMs;
    const read0 = projectionStats.readMs;
    const wip0 = projectionStats.wipMs;
    const emit0 = probe.emitMs;
    const emitUnits0 = probe.emitUnits;
    const t0 = source.stats.transitions.length;
    const apply: number[] = [];
    const reject: number[] = [];
    const timelines: Timeline[] = [];

    /** Time a server write through to the client, keeping the timeline marks. */
    const traced = <A, E>(
      kind: string,
      write: Effect.Effect<{ readonly token: Frontier.Token }>,
      then: (token: Frontier.Token) => Effect.Effect<A, E>,
    ) =>
      Effect.gen(function* () {
        const start = performance.now();
        const written = yield* write;
        const appended = performance.now();
        yield* then(written.token);

        timelines.push({
          kind,
          start,
          appended,
          done: performance.now(),
          received: Array.findFirst(received, (r) => r >= appended),
          handler: model === "circuit" ? Option.none() : Option.some(projectionStats.lastHandler),
        });
      });

    const until = (token: Frontier.Token) => source.until((c) => reachedIn(c.frontier, token));

    for (let k = 0; k < samples; k++) {
      const row = issue(`n${k}`, "p1");
      const a0 = performance.now();
      yield* source.apply(`a${k}`, [Optimistic.upsert("issue", row)]);
      apply.push(performance.now() - a0);
      yield* traced(
        "confirm",
        server.write(workspaceId, {
          txid: `a${k}`,
          changes: [{ op: "upsert", type: "issue", value: row }],
        }),
        (token) => source.accepted(`a${k}`, token),
      );
      yield* traced(
        "other",
        server.append(workspaceId, [upsertIssue(issue(`o${k}`, "p1"), `o${k}`)]),
        until,
      );
      yield* source.apply(`r${k}`, [Optimistic.update("issue", `b${k}`, { status: "done" })]);
      // Another client writes the same row while our update is pending.
      yield* traced(
        "rebase",
        server.append(workspaceId, [upsertIssue({ ...issue(`b${k}`, "p1"), title: "x" }, `x${k}`)]),
        until,
      );
      const r0 = performance.now();
      yield* source.reject(`r${k}`);
      reject.push(performance.now() - r0);
    }

    const serverSteps = Array.filter(source.stats.transitions.slice(t0), (x) =>
      x.cause.startsWith("server"),
    );

    const of = (kind: string) => Array.filter(timelines, (t) => t.kind === kind);
    const totals = (kind: string) => med(Array.map(of(kind), (t) => t.done - t.start));

    /** Server time: from the Events append returning to the last follower Progress before the client is done. */
    const serverMs = (kind: string) =>
      med(
        Array.flatMap(of(kind), (t) =>
          Option.toArray(
            Option.map(
              Array.last(Array.filter(probe.units, (u) => u.at >= t.appended && u.at <= t.done)),
              (u) => u.at - t.appended,
            ),
          ),
        ),
      );

    // Inferred costs: one empty outer transaction on the host, and
    // encoding a checkpoint state of the same shape as workspaceProjection's.
    const emptyTx: number[] = [];

    for (let k = 0; k < 10; k++) emptyTx.push(yield* server.emptyTransaction);

    const StateJson = Schema.fromJsonString(
      Schema.Record(Schema.String, Schema.Record(Schema.String, Schema.Json)),
    );

    const state = Record.fromEntries(
      Array.makeBy(n + 2 * samples + 3, (k) => [`issue\u0000b${k}`, issue(`b${k}`, "p1")] as const),
    );

    const enc: number[] = [];
    const dec: number[] = [];

    for (let k = 0; k < 10; k++) {
      const e0 = performance.now();
      const text = yield* Schema.encodeEffect(StateJson)(state);
      enc.push(performance.now() - e0);
      const d0 = performance.now();
      yield* Schema.decodeEffect(StateJson)(text);
      dec.push(performance.now() - d0);
    }

    const inspected = source.inspect();
    const byKey = Order.mapInput(Order.String, (row: readonly [string, unknown]) => row[0]);

    return {
      model,
      rows: n,
      seedMs: +seedMs.toFixed(0),
      applyMs: med(apply),
      identicalConfirmMs: totals("confirm"),
      otherWriterMs: totals("other"),
      sameRowUnderPendingMs: totals("rebase"),
      rejectMs: med(reject),
      serverMs: {
        confirm: serverMs("confirm"),
        other: serverMs("other"),
        rebase: serverMs("rebase"),
      },
      engineServerTransitionMs: med(Array.map(serverSteps, (x) => x.ms)),
      finalWriterUnits: probe.appends.length,
      handlerMsPerUnit:
        model === "circuit"
          ? null
          : +((projectionStats.handlerMs - handler0) / (projectionStats.units - units0)).toFixed(2),
      // Table model: the handler's parts, per unit, summed in the handler (measured).
      tableMsPerUnit:
        model === "table"
          ? {
              sync: +((projectionStats.syncMs - sync0) / (projectionStats.units - units0)).toFixed(
                3,
              ),
              getMany: +(
                (projectionStats.readMs - read0) /
                (projectionStats.units - units0)
              ).toFixed(3),
              wip: +((projectionStats.wipMs - wip0) / (projectionStats.units - units0)).toFixed(3),
            }
          : null,
      emitMsPerUnit:
        model === "circuit"
          ? +((probe.emitMs - emit0) / Math.max(1, probe.emitUnits - emitUnits0)).toFixed(3)
          : null,
      timeline: {
        confirm: markMedians(Array.map(of("confirm"), marksOf)),
        other: markMedians(Array.map(of("other"), marksOf)),
        rebase: markMedians(Array.map(of("rebase"), marksOf)),
      },
      checkpointRecordsKb: recordKbOf(of("confirm")[0]!),
      inferred: {
        emptyTransactionMs: med(emptyTx),
        checkpointStateEncodeMs: med(enc),
        checkpointStateDecodeMs: med(dec),
      },
      // Convergence: nothing pending, the confirmed rows are the seed, the bulk rows and the
      // 2 x samples new rows, and the visible rows equal the confirmed rows.
      misaligned: source.stats.misaligned,
      pending: inspected.pending.length,
      confirmedRows: inspected.confirmed.size,
      expectedRows: n + 3 + 2 * samples,
      visibleEqualsConfirmed:
        // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- A structural comparison of plain rows.
        JSON.stringify(Array.sort([...inspected.visible], byKey)) ===
        // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- A structural comparison of plain rows.
        JSON.stringify(Array.sort([...inspected.confirmed], byKey)),
    };
  });

const result = await Effect.runPromise(
  Effect.scoped(
    Effect.gen(function* () {
      const server = yield* startReadModelServer(yield* Scope.Scope, model);

      return yield* bench(server).pipe(Effect.provideService(Workspaces, server.workspaces));
    }),
  ),
);

// oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- The executable benchmark emits measurement JSON.
const text = `${JSON.stringify({ bun: Bun.version, at: performance.timeOrigin, ...result }, null, 2)}\n`;

if (out === "") process.stdout.write(text);
else await Bun.write(out, text);

process.exit(0);
