import { expect, spyOn, test } from "bun:test";
import { PgClient } from "@effect/sql-pg";
import { DurableState, MemoryStorage, StreamAddress } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Array, Deferred, Effect, Fiber, Layer, Redacted, Stream, SubscriptionRef } from "effect";
import { PgAdmin } from "../src/admin.ts";
import { runOnce, type CdcStatus } from "../src/cdc.ts";
import { CdcOutput, outputLayer, SlotStatus } from "../src/output.ts";
import { encodePosition, lsnValue } from "../src/position.ts";
import { ReplicationFeed, type Message } from "../src/replication.ts";
import * as Snapshot from "../src/snapshot.ts";
import { begin, commit, config, labels, projects, relation } from "./fixtures.ts";

const statusAddress = StreamAddress.state("pg.changes.__cdc", {
  collections: { slot: { schema: SlotStatus, key: "slot" } },
});

const legacy = {
  slot: config.slot,
  generation: 1,
  consistentPoint: "0/100",
  phase: "streaming",
  tables: ["public.labels", "public.projects"],
} satisfies SlotStatus;

test("legacy status resumes without a snapshot and its next status write persists publication layout", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const output = yield* CdcOutput;
        yield* output.writeStatus(legacy);
        const before = (yield* Streams.collect(statusAddress)).items;
        expect(before).toHaveLength(1);
        expect(before[0]).not.toHaveProperty("value.layout");
        const saved = yield* output.readStatus();
        expect(saved).toEqual({ ...legacy, layout: "publication" });
        const status = yield* SubscriptionRef.make<CdcStatus>({ phase: "starting" });
        const acknowledged: string[] = [];

        const messages: Message[] = [
          begin,
          { tag: "insert", relation: relation(projects), new: { id: 1, name: "live" } },
          commit,
        ];

        expect(
          yield* runOnce(config, status).pipe(
            Effect.provideService(
              PgAdmin,
              PgAdmin.of({
                inspect: () =>
                  Effect.succeed({
                    tables: [projects, labels],
                    slot: { confirmed: "0/100", active: false },
                  }),
                dropSlot: () => Effect.die("normal resume must retain the slot"),
              }),
            ),
            Effect.provideService(
              ReplicationFeed,
              ReplicationFeed.of({
                exportSnapshot: () => Effect.die("normal resume must not export a snapshot"),
                connect: (lsn) => {
                  expect(lsn).toBe("0/100");

                  return Effect.succeed({
                    startLsn: lsn,
                    events: Stream.fromIterable(messages),
                    acknowledge: (lsn) =>
                      Effect.sync(() => {
                        acknowledged.push(lsn);
                      }),
                  });
                },
              }),
            ),
          ),
        ).toBe(false);
        expect(acknowledged).toEqual(["0/120"]);
        const data = yield* output.open([projects, labels]);
        expect((yield* Streams.collect(data.address)).items).toMatchObject([
          { value: { id: 1, name: "live" } },
        ]);

        // Healthy resume does not write status. Its next write must carry the
        // normalized layout, including when it just advances the saved point.
        expect(saved).toBeDefined();

        if (!saved) return;
        yield* output.writeStatus({ ...legacy, consistentPoint: "0/120", layout: saved.layout });
        const after = (yield* Streams.collect(statusAddress)).items;
        expect(after).toHaveLength(2);
        expect(after[1]).toMatchObject({
          value: { ...legacy, consistentPoint: "0/120", layout: "publication" },
        });
      }),
    ).pipe(
      Effect.provide(outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol()))),
    ),
  );
});

for (const boundary of ["reset", "marker", "reset-ack", "snapshot-start", "page", "snapshot-end"]) {
  test(`legacy publication truncate recovers after durable ${boundary}`, async () => {
    const fixture = {
      projects: [{ id: 2, name: "other table survived" }],
      labels: [{ id: 9, name: "after truncate" }],
    } as const;

    const copy = spyOn(Snapshot, "copySnapshot").mockImplementation(
      (config, _snapshot, _tables, page) =>
        Effect.gen(function* () {
          yield* page(projects, fixture.projects);
          yield* page(labels, fixture.labels);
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
            const data = yield* output.open([projects, labels]);
            const status = yield* SubscriptionRef.make<CdcStatus>({ phase: "starting" });
            const reached = yield* Deferred.make<void>();
            let stopping = true;
            let slotExists = true;
            let confirmed = "0/100";
            let exports = 0;
            const writes: SlotStatus[] = [];

            const pause = (point: string) =>
              stopping && point === boundary
                ? Deferred.succeed(reached, undefined).pipe(Effect.andThen(Effect.never))
                : Effect.void;

            const seed = encodePosition({ generation: 1, lsn: confirmed, phase: 1 });
            yield* data.append(
              seed,
              DurableState.changes(data.address, { offset: seed }, [
                DurableState.upsert("projects", fixture.projects[0]),
                DurableState.upsert("labels", { id: 1, name: "truncated" }),
              ]),
            );
            yield* output.writeStatus(legacy);
            expect((yield* Streams.collect(statusAddress)).items[0]).not.toHaveProperty(
              "value.layout",
            );

            const admin = PgAdmin.of({
              inspect: () =>
                Effect.sync(() => ({
                  tables: [projects, labels],
                  slot: slotExists ? { confirmed, active: false } : undefined,
                })),
              dropSlot: () =>
                Effect.sync(() => {
                  slotExists = false;
                }),
            });

            const feed = ReplicationFeed.of({
              exportSnapshot: () =>
                Effect.sync(() => {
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
                  acknowledge: (lsn) =>
                    Effect.sync(() => {
                      confirmed = lsn;
                    }).pipe(Effect.andThen(pause(lsn === "0/180" ? "reset-ack" : "other-ack"))),
                });
              },
            });

            const intercepted = CdcOutput.of({
              ...output,
              writeStatus: (saved) =>
                output.writeStatus(saved).pipe(
                  Effect.tap(() =>
                    Effect.sync(() => {
                      writes.push(saved);
                    }),
                  ),
                  Effect.andThen(
                    pause(
                      saved.generation === 1 && saved.phase === "snapshotting"
                        ? "marker"
                        : "other-status",
                    ),
                  ),
                ),
              open: (tables) =>
                output.open(tables).pipe(
                  Effect.map((opened) => ({
                    ...opened,
                    append: (seq, events, operations) =>
                      opened.append(seq, events, operations).pipe(
                        Effect.tap(() => {
                          const first = events[0];

                          return pause(
                            first && StreamAddress.isControl(first)
                              ? first.headers.control
                              : "page",
                          );
                        }),
                      ),
                  })),
                ),
            });

            const loop = () =>
              Effect.scoped(runOnce(config, status)).pipe(
                Effect.repeat({ while: (resnapshot) => resnapshot }),
                Effect.provideService(PgAdmin, admin),
                Effect.provideService(ReplicationFeed, feed),
                Effect.provideService(CdcOutput, intercepted),
              );

            const first = yield* loop().pipe(Effect.forkScoped);
            yield* Deferred.await(reached).pipe(Effect.timeout("2 seconds"));
            expect(confirmed).toBe(
              boundary === "reset" || boundary === "marker"
                ? "0/100"
                : boundary === "reset-ack"
                  ? "0/180"
                  : "0/200",
            );
            const interruptedGeneration = (yield* output.readStatus())?.generation ?? 0;
            yield* Fiber.interrupt(first);
            stopping = false;
            yield* loop();

            expect(confirmed).toBe("0/500");
            expect(exports).toBe(boundary.startsWith("snapshot-") || boundary === "page" ? 2 : 1);
            const saved = yield* output.readStatus();
            expect(saved).toMatchObject({ phase: "streaming", layout: "publication" });
            expect(saved?.generation).toBeGreaterThan(interruptedGeneration);
            expect(writes.length).toBeGreaterThan(0);

            for (const written of writes) expect(written.layout).toBe("publication");
            const statusEvents = (yield* Streams.collect(statusAddress)).items;

            for (const event of statusEvents.slice(1))
              expect(event).toMatchObject({ value: { layout: "publication" } });
            const events = (yield* Streams.collect(data.address)).items;

            const materialized = DurableState.materialize(
              DurableState.materialized(data.address),
              events,
            );

            expect([...(materialized.rows.projects?.values() ?? [])]).toEqual([
              ...fixture.projects,
            ]);
            expect([...(materialized.rows.labels?.values() ?? [])]).toEqual([...fixture.labels]);
            const controls = Array.filter(events, StreamAddress.isControl);
            expect(
              Array.filter(controls, (event) => event.headers.control === "reset"),
            ).toHaveLength(1);
            const lastGeneration = saved?.generation ?? 0;
            expect(controls.slice(-2)).toMatchObject([
              {
                headers: {
                  control: "snapshot-start",
                  offset: encodePosition({ generation: lastGeneration, lsn: "0/200", phase: 0 }),
                },
              },
              {
                headers: {
                  control: "snapshot-end",
                  offset: encodePosition({
                    generation: lastGeneration,
                    lsn: "0/200",
                    phase: 0,
                    page: 0xffffffff,
                  }),
                },
              },
            ]);
          }),
        ).pipe(
          Effect.provide(
            outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
          ),
        ),
      );
    } finally {
      copy.mockRestore();
    }
  });
}
