import { expect, spyOn, test } from "bun:test";
import { PgClient } from "@effect/sql-pg";
import { DurableState, MemoryStorage } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import {
  Array,
  Cause,
  Deferred,
  Effect,
  Fiber,
  Exit,
  Layer,
  Option,
  Queue,
  Redacted,
  Stream,
  SubscriptionRef,
} from "effect";
import { PgAdmin } from "../src/admin.ts";
import { ReplicationFeed } from "../src/replication.ts";
import { runOnce, type CdcStatus } from "../src/cdc.ts";
import { CdcOutput, outputLayer } from "../src/output.ts";
import * as Snapshot from "../src/snapshot.ts";
import { adminFixture, TestFeed, testFeedLayer } from "../src/testing.ts";
import { config, projects, labels } from "./fixtures.ts";

test("empty snapshot key fails typed before row output and never ACKs", async () => {
  // Keep the runOnce snapshot callback real; substitute only the SQL page source.
  const copy = spyOn(Snapshot, "copySnapshot").mockImplementation(
    (config, _snapshot, _tables, page) =>
      page(projects, [{ id: "", name: "empty" }]).pipe(
        Effect.scoped,
        // Match copySnapshot's service boundary; the lazy pool opens no connections.
        Effect.provide(PgClient.layer({ url: Redacted.make(config.url), minConnections: 0 })),
      ),
  );

  try {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const testFeed = yield* TestFeed;
          const output = yield* CdcOutput;
          const status = yield* SubscriptionRef.make<CdcStatus>({ phase: "starting" });
          const exit = yield* Effect.exit(runOnce(config, status));
          expect(copy).toHaveBeenCalledTimes(1);
          expect(Exit.isFailure(exit)).toBe(true);

          if (Exit.isFailure(exit)) {
            expect(Cause.hasDies(exit.cause)).toBe(false);
            expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
              _tag: "UnsupportedKey",
            });
          }

          expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
          const data = yield* output.open([projects]);
          expect((yield* Streams.collect(data.address)).items).toMatchObject([
            { headers: { control: "snapshot-start" } },
          ]);
          expect(yield* output.readStatus()).toMatchObject({ phase: "snapshotting" });
        }),
      ).pipe(
        Effect.provide(
          Layer.merge(
            outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
            Layer.merge(testFeedLayer, adminFixture({ tables: [projects], slot: undefined })),
          ),
        ),
      ),
    );
  } finally {
    copy.mockRestore();
  }
});

for (const scenario of ["lost", "interrupted", "changed", "orphan"] as const) {
  test(`${scenario} startup re-snapshots in a higher generation before connecting`, async () => {
    const copy = spyOn(Snapshot, "copySnapshot").mockImplementation(
      (config, _snapshot, _tables, page) =>
        page(projects, [{ id: 2, name: "fresh" }]).pipe(
          Effect.scoped,
          Effect.provide(PgClient.layer({ url: Redacted.make(config.url), minConnections: 0 })),
        ),
    );

    const calls: string[] = [];

    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const output = yield* CdcOutput;
            const data = yield* output.open([projects]);
            yield* data.append(
              "000000",
              DurableState.changes(data.address, {}, [
                DurableState.upsert("projects", { id: 1, name: "stale" }),
              ]),
            );

            if (scenario !== "orphan")
              yield* output.writeStatus({
                slot: config.slot,
                generation: 1,
                consistentPoint: "0/10",
                phase: scenario === "interrupted" ? "snapshotting" : "streaming",
                tables: scenario === "changed" ? ["public.removed"] : ["public.projects"],
              });
            const status = yield* SubscriptionRef.make<CdcStatus>({ phase: "starting" });
            yield* runOnce(config, status);
            expect(calls).toEqual(
              scenario === "lost" ? ["export", "connect:0/20"] : ["drop", "export", "connect:0/20"],
            );
            const events = (yield* Streams.collect(data.address)).items;
            const generation = scenario === "orphan" ? "000001" : "000002";
            expect(
              Array.map(events.slice(1), (event) => event.headers.offset?.slice(0, 6)),
            ).toEqual([generation, generation, generation]);
            expect([
              ...DurableState.materialize(
                DurableState.materialized(data.address),
                events,
              ).rows.projects!.values(),
            ]).toEqual([{ id: 2, name: "fresh" }]);
            expect(yield* output.readStatus()).toMatchObject({
              phase: "streaming",
              generation: scenario === "orphan" ? 1 : 2,
            });
          }),
        ).pipe(
          Effect.provide(
            Layer.merge(
              outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
              Layer.merge(
                Layer.succeed(
                  PgAdmin,
                  PgAdmin.of({
                    inspect: () =>
                      Effect.succeed({
                        tables: [projects],
                        slot:
                          scenario === "lost" ? undefined : { confirmed: "0/999", active: false },
                      }),
                    dropSlot: () =>
                      Effect.sync(() => {
                        calls.push("drop");
                      }),
                  }),
                ),
                Layer.succeed(
                  ReplicationFeed,
                  ReplicationFeed.of({
                    exportSnapshot: () =>
                      Effect.sync(() => {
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
          ),
        ),
      );
    } finally {
      copy.mockRestore();
    }
  });
}

for (const stopAt of ["intent", "drop", "export", "exported-status"] as const) {
  test(`stop after ${stopAt} persists recovery intent and repeated stops increase generation`, async () => {
    const fixture = [
      { id: 2, name: "fresh project" },
      { id: 3, name: "fresh label" },
    ] as const;

    const copy = spyOn(Snapshot, "copySnapshot").mockImplementation(
      (config, _snapshot, _tables, page) =>
        Effect.gen(function* () {
          yield* page(projects, [fixture[0]]);
          yield* page(labels, [fixture[1]]);
        }).pipe(
          Effect.scoped,
          Effect.provide(PgClient.layer({ url: Redacted.make(config.url), minConnections: 0 })),
        ),
    );

    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const output = yield* CdcOutput;
            const feed = yield* ReplicationFeed;
            const data = yield* output.open([projects, labels]);
            let slotExists = stopAt === "drop";
            let exports = 0;
            let connects = 0;
            const status = yield* SubscriptionRef.make<CdcStatus>({ phase: "starting" });
            yield* data.append(
              "000001-0000000000000010-1-00000000",
              DurableState.changes(data.address, {}, [
                DurableState.upsert("projects", { id: 1, name: "deleted while stopped" }),
              ]),
            );
            yield* output.writeStatus({
              slot: config.slot,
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

              const interrupted = yield* Effect.scoped(runOnce(config, status)).pipe(
                Effect.provideService(
                  PgAdmin,
                  PgAdmin.of({
                    inspect: () =>
                      Effect.sync(() => ({
                        tables: [projects, labels],
                        slot: slotExists ? { confirmed: "0/20", active: false } : undefined,
                      })),
                    dropSlot: () =>
                      Effect.sync(() => {
                        slotExists = false;
                      }).pipe(Effect.andThen(pause("drop"))),
                  }),
                ),
                Effect.provideService(
                  ReplicationFeed,
                  ReplicationFeed.of({
                    ...feed,
                    exportSnapshot: () =>
                      feed.exportSnapshot().pipe(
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
                    writeStatus: (saved) =>
                      output
                        .writeStatus(saved)
                        .pipe(
                          Effect.andThen(
                            pause(saved.consistentPoint === "" ? "intent" : "exported-status"),
                          ),
                        ),
                  }),
                ),
                Effect.forkScoped,
              );

              yield* Deferred.await(reached).pipe(Effect.timeout("2 seconds"));
              yield* Fiber.interrupt(interrupted);
              expect(yield* output.readStatus()).toMatchObject({
                generation: index + 2,
                phase: "snapshotting",
                consistentPoint: boundary === "exported-status" ? "0/10" : "",
                tables: ["public.labels", "public.projects"],
              });
              expect(connects).toBe(0);
              expect(copy).not.toHaveBeenCalled();
              expect((yield* Streams.collect(data.address)).items).toHaveLength(1);
            }

            const connected = yield* Deferred.make<void>();

            const resumed = yield* Effect.scoped(runOnce(config, status)).pipe(
              Effect.provideService(
                PgAdmin,
                PgAdmin.of({
                  inspect: () =>
                    Effect.succeed({
                      tables: [projects, labels],
                      slot: { confirmed: "0/20", active: false },
                    }),
                  dropSlot: () =>
                    Effect.sync(() => {
                      slotExists = false;
                    }),
                }),
              ),
              Effect.provideService(
                ReplicationFeed,
                ReplicationFeed.of({
                  ...feed,
                  exportSnapshot: () =>
                    feed.exportSnapshot().pipe(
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

            yield* Deferred.await(connected).pipe(Effect.timeout("2 seconds"));
            yield* Fiber.interrupt(resumed);
            expect(exports).toBe(stopAt === "intent" || stopAt === "drop" ? 2 : 3);
            expect(copy).toHaveBeenCalledTimes(1);
            expect(yield* output.readStatus()).toMatchObject({
              generation: 4,
              phase: "streaming",
              consistentPoint: "0/10",
            });
            const events = (yield* Streams.collect(data.address)).items;
            expect(events.slice(1)).toMatchObject([
              {
                headers: {
                  control: "snapshot-start",
                  offset: "000004-0000000000000010-0-00000000",
                },
              },
              { value: fixture[0] },
              { value: fixture[1] },
              {
                headers: { control: "snapshot-end", offset: "000004-0000000000000010-0-ffffffff" },
              },
            ]);
            const state = DurableState.materialize(DurableState.materialized(data.address), events);
            expect([...state.rows.projects!.values()]).toEqual([fixture[0]]);
            expect([...state.rows.labels!.values()]).toEqual([fixture[1]]);
          }),
        ).pipe(
          Effect.provide(
            Layer.merge(
              outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
              testFeedLayer,
            ),
          ),
        ),
      );
    } finally {
      copy.mockRestore();
    }
  });
}
