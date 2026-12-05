/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and fixtures. */
import { expect, it } from "@effect/vitest";
import { DurableState } from "@streamsy/core";
import { Array, Cause, Deferred, Effect, Exit, Fiber, Layer, Option, Queue, Stream } from "effect";
import { PgAdmin } from "../src/admin.ts";
import { CdcOutput, type SlotRecord } from "../src/output.ts";
import { ReplicationFeed } from "../src/replication.ts";
import { initialStatus, pass, type Status, type StatusSink } from "../src/run.ts";
import { adminFixture, snapshotFixture, TestFeed, testFeedLayer } from "./support/feed.ts";
import {
  events,
  labels,
  materialize,
  memoryOutput,
  options,
  projects,
  resolved,
} from "./support/fixtures.ts";

/** A sink that keeps every status the pass reports. */
const recordingSink = () => {
  const seen: Status[] = [];
  let current = initialStatus;

  const sink: StatusSink = (update) =>
    Effect.sync(() => {
      current = update(current);
      seen.push(current);
    });

  return { sink, seen };
};

const ignore: StatusSink = () => Effect.void;

it.effect("empty snapshot key fails typed before row output and never ACKs", () => {
  const calls = { count: 0 };

  return Effect.scoped(
    Effect.gen(function* () {
      const testFeed = yield* TestFeed;
      const output = yield* CdcOutput;
      const exit = yield* Effect.exit(pass(resolved, ignore));
      expect(calls.count).toBe(1);
      expect(Exit.isFailure(exit)).toBe(true);

      if (Exit.isFailure(exit)) {
        expect(Cause.hasDies(exit.cause)).toBe(false);
        expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
          _tag: "UnsupportedKey",
        });
      }

      expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
      expect(yield* events).toMatchObject([{ headers: { control: "snapshot-start" } }]);
      expect(Option.getOrThrow(yield* output.readRecord)).toMatchObject({ phase: "snapshotting" });
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        memoryOutput,
        testFeedLayer,
        adminFixture({ tables: [projects], slot: undefined }),
        snapshotFixture([[projects, [{ id: "", name: "empty" }]]], calls),
      ),
    ),
  );
});

it.effect("a pass reports snapshotting, then streaming with its generation and LSN", () => {
  const { sink, seen } = recordingSink();

  return Effect.scoped(
    Effect.gen(function* () {
      const feed = yield* TestFeed;
      const running = yield* pass(resolved, sink).pipe(Effect.forkScoped);
      yield* feed.offer({ tag: "begin", xid: 7, commitLsn: "0/30", commitTime: 1n });
      yield* feed.offer({
        tag: "commit",
        flags: 0,
        commitLsn: "0/30",
        commitEndLsn: "0/40",
        commitTime: 1n,
      });
      expect(yield* Queue.take(feed.acknowledgements)).toBe("0/40");
      yield* Fiber.interrupt(running);
      expect(Array.map(seen, (status) => status.state)).toEqual([
        "snapshotting",
        "snapshotting",
        "streaming",
        "streaming",
      ]);
      expect(seen.at(-1)).toMatchObject({
        generation: Option.some(1),
        lsn: Option.some("0000000000000040"),
      });
      expect(seen[1]?.lsn).toEqual(Option.some("0000000000000010"));
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        memoryOutput,
        testFeedLayer,
        adminFixture({ tables: [projects], slot: undefined }),
        snapshotFixture([[projects, [{ id: 1, name: "row" }]]]),
      ),
    ),
  );
});

for (const scenario of ["lost", "interrupted", "changed", "orphan"] as const) {
  it.effect(`${scenario} startup re-snapshots in a higher generation before connecting`, () =>
    Effect.gen(function* () {
      const calls: string[] = [];

      yield* Effect.scoped(
        Effect.gen(function* () {
          const output = yield* CdcOutput;
          const data = yield* output.open;
          yield* data.append(
            "000000",
            DurableState.changes(data.address, [
              DurableState.upsert("projects", { id: 1, name: "stale" }),
            ]),
          );

          if (scenario !== "orphan")
            yield* output.writeRecord({
              slot: options.slot,
              generation: 1,
              consistentPoint: "0/10",
              phase: scenario === "interrupted" ? "snapshotting" : "streaming",
              tables: scenario === "changed" ? ["public.removed"] : ["public.projects"],
            });
          expect(yield* pass(resolved, ignore)).toBe(false);
          expect(calls).toEqual(
            scenario === "lost" ? ["export", "connect:0/20"] : ["drop", "export", "connect:0/20"],
          );
          const items = yield* events;
          const generation = scenario === "orphan" ? "000001" : "000002";
          expect(
            Array.map(Array.filter(items.slice(1), DurableState.isChange), (event) =>
              event.headers.txid?.slice(0, 6),
            ),
          ).toEqual([generation]);
          expect([...(materialize(items).rows.projects?.values() ?? [])]).toEqual([
            { id: 2, name: "fresh" },
          ]);
          expect(Option.getOrThrow(yield* output.readRecord)).toMatchObject({
            phase: "streaming",
            generation: scenario === "orphan" ? 1 : 2,
          });
        }),
      ).pipe(
        Effect.provide(
          Layer.mergeAll(
            memoryOutput,
            snapshotFixture([[projects, [{ id: 2, name: "fresh" }]]]),
            Layer.succeed(
              PgAdmin,
              PgAdmin.of({
                inspect: Effect.succeed({
                  tables: [projects],
                  slot: scenario === "lost" ? undefined : { confirmed: "0/999", active: false },
                }),
                dropSlot: Effect.sync(() => {
                  calls.push("drop");
                }),
              }),
            ),
            Layer.succeed(
              ReplicationFeed,
              ReplicationFeed.of({
                exportSnapshot: Effect.sync(() => {
                  calls.push("export");

                  return { lsn: "0/20", name: "fixture" };
                }),
                connect: (lsn) =>
                  Effect.sync(() => {
                    calls.push(`connect:${lsn}`);

                    return { events: Stream.empty, acknowledge: () => Effect.void };
                  }),
              }),
            ),
          ),
        ),
      );
    }),
  );
}

it.effect("a streaming record with the same tables and an existing slot resumes", () =>
  Effect.gen(function* () {
    const acknowledged: string[] = [];

    yield* Effect.gen(function* () {
      const output = yield* CdcOutput;
      yield* output.writeRecord({
        slot: options.slot,
        generation: 3,
        consistentPoint: "0/10",
        phase: "streaming",
        tables: ["public.labels", "public.projects"],
      });
      expect(yield* pass(resolved, ignore)).toBe(false);
      expect(acknowledged).toEqual([]);
      expect(yield* events).toHaveLength(0);
      expect(Option.getOrThrow(yield* output.readRecord)).toMatchObject({ generation: 3 });
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          memoryOutput,
          snapshotFixture([]),
          Layer.succeed(
            PgAdmin,
            PgAdmin.of({
              inspect: Effect.succeed({
                tables: [projects, labels],
                slot: { confirmed: "0/100", active: false },
              }),
              dropSlot: Effect.die("resume must keep the slot"),
            }),
          ),
          Layer.succeed(
            ReplicationFeed,
            ReplicationFeed.of({
              exportSnapshot: Effect.die("resume must not export a snapshot"),
              connect: (lsn) => {
                expect(lsn).toBe("0/100");

                return Effect.succeed({
                  startLsn: lsn,
                  events: Stream.empty,
                  acknowledge: (ack) =>
                    Effect.sync(() => {
                      acknowledged.push(ack);
                    }),
                });
              },
            }),
          ),
        ),
      ),
    );
  }),
);

for (const stopAt of ["intent", "drop", "export", "exported-status"] as const) {
  it.effect(
    `stop after ${stopAt} persists recovery intent and repeated stops increase generation`,
    () =>
      Effect.gen(function* () {
        const fixture = [
          { id: 2, name: "fresh project" },
          { id: 3, name: "fresh label" },
        ] as const;

        const copies = { count: 0 };

        yield* Effect.scoped(
          Effect.gen(function* () {
            const output = yield* CdcOutput;
            const feed = yield* ReplicationFeed;
            const data = yield* output.open;
            let slotExists = stopAt === "drop";
            let exports = 0;
            let connects = 0;
            yield* data.append(
              "000001-0000000000000010-1-00000000",
              DurableState.changes(data.address, [
                DurableState.upsert("projects", { id: 1, name: "deleted while stopped" }),
              ]),
            );
            yield* output.writeRecord({
              slot: options.slot,
              generation: 1,
              consistentPoint: "0/10",
              phase: "streaming",
              tables: stopAt === "drop" ? ["public.removed"] : ["public.labels", "public.projects"],
            });

            // Stop once at the selected boundary, then again after slot export.
            // This also covers replacing a slot left by an earlier interrupted attempt.
            for (const [index, boundary] of [stopAt, "export"].entries()) {
              const reached = yield* Deferred.make<void>();

              const pause = (point: string) =>
                point === boundary
                  ? Deferred.succeed(reached, undefined).pipe(Effect.andThen(Effect.never))
                  : Effect.void;

              const interrupted = yield* Effect.scoped(pass(resolved, ignore)).pipe(
                Effect.provideService(
                  PgAdmin,
                  PgAdmin.of({
                    inspect: Effect.sync(() => ({
                      tables: [projects, labels],
                      slot: slotExists ? { confirmed: "0/20", active: false } : undefined,
                    })),
                    dropSlot: Effect.sync(() => {
                      slotExists = false;
                    }).pipe(Effect.andThen(pause("drop"))),
                  }),
                ),
                Effect.provideService(
                  ReplicationFeed,
                  ReplicationFeed.of({
                    ...feed,
                    exportSnapshot: feed.exportSnapshot.pipe(
                      Effect.tap(() =>
                        Effect.sync(() => {
                          slotExists = true;
                          exports++;
                        }),
                      ),
                      Effect.tap(() => pause("export")),
                    ),
                    connect: (lsn) =>
                      feed.connect(lsn).pipe(
                        Effect.tap(() =>
                          Effect.sync(() => {
                            connects++;
                          }),
                        ),
                      ),
                  }),
                ),
                Effect.provideService(
                  CdcOutput,
                  CdcOutput.of({
                    ...output,
                    writeRecord: (saved: SlotRecord) =>
                      output
                        .writeRecord(saved)
                        .pipe(
                          Effect.andThen(
                            pause(saved.consistentPoint === "" ? "intent" : "exported-status"),
                          ),
                        ),
                  }),
                ),
                Effect.forkScoped,
              );

              yield* Deferred.await(reached);
              yield* Fiber.interrupt(interrupted);
              expect(Option.getOrThrow(yield* output.readRecord)).toMatchObject({
                generation: index + 2,
                phase: "snapshotting",
                consistentPoint: boundary === "exported-status" ? "0/10" : "",
                tables: ["public.labels", "public.projects"],
              });
              expect(connects).toBe(0);
              expect(copies.count).toBe(0);
              expect(yield* events).toHaveLength(1);
            }

            const connected = yield* Deferred.make<void>();

            const resumed = yield* Effect.scoped(pass(resolved, ignore)).pipe(
              Effect.provideService(
                PgAdmin,
                PgAdmin.of({
                  inspect: Effect.succeed({
                    tables: [projects, labels],
                    slot: { confirmed: "0/20", active: false },
                  }),
                  dropSlot: Effect.sync(() => {
                    slotExists = false;
                  }),
                }),
              ),
              Effect.provideService(
                ReplicationFeed,
                ReplicationFeed.of({
                  ...feed,
                  exportSnapshot: feed.exportSnapshot.pipe(
                    Effect.tap(() =>
                      Effect.sync(() => {
                        slotExists = true;
                        exports++;
                      }),
                    ),
                  ),
                  connect: (lsn) =>
                    feed
                      .connect(lsn)
                      .pipe(Effect.tap(() => Deferred.succeed(connected, undefined))),
                }),
              ),
              Effect.forkScoped,
            );

            yield* Deferred.await(connected);
            yield* Fiber.interrupt(resumed);
            expect(exports).toBe(stopAt === "intent" || stopAt === "drop" ? 2 : 3);
            expect(copies.count).toBe(1);
            expect(Option.getOrThrow(yield* output.readRecord)).toMatchObject({
              generation: 4,
              phase: "streaming",
              consistentPoint: "0/10",
            });
            const items = yield* events;
            expect(items.slice(1)).toMatchObject([
              { headers: { control: "snapshot-start" } },
              {
                value: fixture[0],
                headers: { txid: expect.stringMatching(/^000004-0000000000000010-0-[0-9a-f]{8}$/) },
              },
              {
                value: fixture[1],
                headers: { txid: expect.stringMatching(/^000004-0000000000000010-0-[0-9a-f]{8}$/) },
              },
              { headers: { control: "snapshot-end" } },
            ]);
            const state = materialize(items);
            expect([...(state.rows.projects?.values() ?? [])]).toEqual([fixture[0]]);
            expect([...(state.rows.labels?.values() ?? [])]).toEqual([fixture[1]]);
          }),
        ).pipe(
          Effect.provide(
            Layer.mergeAll(
              memoryOutput,
              testFeedLayer,
              snapshotFixture(
                [
                  [projects, [fixture[0]]],
                  [labels, [fixture[1]]],
                ],
                copies,
              ),
            ),
          ),
        );
      }),
  );
}
