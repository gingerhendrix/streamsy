/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and fixtures. */
import { expect, it } from "@effect/vitest";
import { DurableState } from "@streamsy/core";
import { Array, Deferred, Effect, Fiber, Layer, Option, Stream, String } from "effect";
import { PgAdmin } from "../src/admin.ts";
import { CdcOutput, type DataOutput, type SlotRecord } from "../src/output.ts";
import { encodePosition, lsnValue } from "../src/position.ts";
import { ReplicationFeed, type Message } from "../src/replication.ts";
import { pass } from "../src/run.ts";
import { snapshotFixture } from "./support/feed.ts";
import {
  begin,
  commit,
  events,
  labels,
  materialize,
  memoryOutput,
  options,
  projects,
  relation,
  resolved,
  slotRecords,
} from "./support/fixtures.ts";

const streaming = {
  slot: options.slot,
  generation: 1,
  consistentPoint: "0/100",
  phase: "streaming",
  tables: ["public.labels", "public.projects"],
} satisfies SlotRecord;

const fixture = {
  projects: [{ id: 2, name: "other table survived" }],
  labels: [{ id: 9, name: "after truncate" }],
} as const;

// A process stop at each durable step of TRUNCATE recovery: the reset append, the
// recovery marker, the reset ACK, and each append of the new snapshot bracket.
for (const boundary of ["reset", "marker", "reset-ack", "snapshot-start", "page", "snapshot-end"]) {
  it.effect(`publication truncate recovers after durable ${boundary}`, () =>
    Effect.scoped(
      Effect.gen(function* () {
        const output = yield* CdcOutput;
        const data = yield* output.open;
        const reached = yield* Deferred.make<void>();
        let stopping = true;
        let slotExists = true;
        let confirmed = "0/100";
        let exports = 0;
        const writes: SlotRecord[] = [];

        const pause = (point: string) =>
          stopping && point === boundary
            ? Deferred.succeed(reached, undefined).pipe(Effect.andThen(Effect.never))
            : Effect.void;

        const seed = encodePosition({ generation: 1, lsn: confirmed, phase: 1 });
        yield* data.append(
          seed,
          DurableState.changes(
            data.address,
            [
              DurableState.upsert("projects", fixture.projects[0]),
              DurableState.upsert("labels", { id: 1, name: "truncated" }),
            ],
            { position: seed },
          ),
        );
        yield* output.writeRecord(streaming);

        const admin = PgAdmin.of({
          inspect: Effect.sync(() => ({
            tables: [projects, labels],
            slot: slotExists ? { confirmed, active: false } : undefined,
          })),
          dropSlot: Effect.sync(() => {
            slotExists = false;
          }),
        });

        const feed = ReplicationFeed.of({
          exportSnapshot: Effect.sync(() => {
            slotExists = true;
            confirmed = "0/200";
            exports++;

            return { lsn: confirmed, name: "fixture" };
          }),
          connect: (lsn) => {
            const messages: Message[] =
              lsnValue(lsn) < lsnValue("0/180")
                ? [
                    begin,
                    {
                      tag: "truncate",
                      relations: [relation(labels, true)],
                      cascade: false,
                      restartIdentity: false,
                    },
                    { ...commit, commitEndLsn: "0/180" },
                  ]
                : [{ tag: "keepalive", walEnd: "0/500", caughtUp: true, respond: true }];

            return Effect.succeed({
              startLsn: lsn,
              events: Stream.fromIterable(messages),
              acknowledge: (acknowledged) =>
                Effect.sync(() => {
                  confirmed = acknowledged;
                }).pipe(
                  Effect.andThen(pause(acknowledged === "0/180" ? "reset-ack" : "other-ack")),
                ),
            });
          },
        });

        const intercepted = CdcOutput.of({
          readRecord: output.readRecord,
          writeRecord: (saved) =>
            output.writeRecord(saved).pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  writes.push(saved);
                }),
              ),
              Effect.andThen(
                pause(
                  saved.generation === 1 && saved.phase === "snapshotting"
                    ? "marker"
                    : "other-record",
                ),
              ),
            ),
          open: output.open.pipe(
            Effect.map((opened): DataOutput => ({
              ...opened,
              append: (seq, items) =>
                opened.append(seq, items).pipe(
                  Effect.tap(() => {
                    const first = items[0];

                    return pause(DurableState.isControl(first) ? first.headers.control : "page");
                  }),
                ),
            })),
          ),
        });

        const run = () =>
          Effect.scoped(pass(resolved, () => Effect.void)).pipe(
            Effect.repeat({ while: (resnapshot) => resnapshot }),
            Effect.provideService(PgAdmin, admin),
            Effect.provideService(ReplicationFeed, feed),
            Effect.provideService(CdcOutput, intercepted),
          );

        const first = yield* run().pipe(Effect.forkScoped);
        yield* Deferred.await(reached);
        expect(confirmed).toBe(
          boundary === "reset" || boundary === "marker"
            ? "0/100"
            : boundary === "reset-ack"
              ? "0/180"
              : "0/200",
        );
        const interruptedGeneration = Option.getOrThrow(yield* output.readRecord).generation;
        yield* Fiber.interrupt(first);
        stopping = false;
        yield* run();

        expect(confirmed).toBe("0/500");
        expect(exports).toBe(boundary.startsWith("snapshot-") || boundary === "page" ? 2 : 1);
        const saved = Option.getOrThrow(yield* output.readRecord);
        expect(saved).toMatchObject({ phase: "streaming", tables: streaming.tables });
        expect(saved.generation).toBeGreaterThan(interruptedGeneration);
        expect(writes.length).toBeGreaterThan(0);
        // Every record write is a valid slot record. Its Stream-Seq order matches the write order.
        const records = yield* slotRecords;

        // Each record is the only change of its append, so its txid is `<Stream-Seq>:0`.
        const positions = Array.map(
          Array.filter(records, DurableState.isChange),
          (record) => record.headers.txid ?? "",
        );

        expect(positions).toEqual(Array.sort(positions, String.Order));

        const items = yield* events;
        const state = materialize(items);
        expect([...(state.rows.projects?.values() ?? [])]).toEqual([...fixture.projects]);
        expect([...(state.rows.labels?.values() ?? [])]).toEqual([...fixture.labels]);
        const controls = Array.filter(items, DurableState.isControl);
        expect(Array.filter(controls, (event) => event.headers.control === "reset")).toHaveLength(
          1,
        );
        expect(controls.slice(-2)).toEqual([
          { headers: { control: "snapshot-start" } },
          { headers: { control: "snapshot-end" } },
        ]);
        // The snapshot rows carry the new generation's position in their default txid.
        const snapshot = encodePosition({ generation: saved.generation, lsn: "0/200", phase: 0 });
        const prefix = snapshot.slice(0, -"00000000".length);
        expect(
          Array.some(Array.filter(items, DurableState.isChange), (change) =>
            (change.headers.txid ?? "").startsWith(prefix),
          ),
        ).toBe(true);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          memoryOutput,
          snapshotFixture([
            [projects, fixture.projects],
            [labels, fixture.labels],
          ]),
        ),
      ),
    ),
  );
}
