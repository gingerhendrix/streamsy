import { expect, test } from "bun:test";
import {
  AppendConflict,
  DurableState,
  MemoryStorage,
  StreamAddress,
  StreamId,
} from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Cause, Deferred, Effect, Exit, Fiber, Layer, Option, Queue, Schema, Stream } from "effect";
import { consume } from "@streamsy/postgres-cdc";
import { ReplicationFeed, type Message } from "@streamsy/postgres-cdc/replication";
import { TestFeed, testFeedLayer } from "@streamsy/postgres-cdc/testing";
import { CdcOutput, outputLayer } from "../src/output.ts";
import { config, projects, labels, relation, begin, commit } from "./fixtures.ts";

test("crash after durable append before ACK redelivers through the bounded test feed without adding rows", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const output = yield* CdcOutput;
        const feed = yield* ReplicationFeed;
        const testFeed = yield* TestFeed;
        const data = yield* output.open([projects, labels]);
        const session = yield* feed.connect("0/0");
        const appended = yield* Deferred.make<void>();
        const gate = yield* Deferred.make<void>();
        let outcomes: string[] = [];

        const gated = {
          ...data,
          append: (...args: Parameters<typeof data.append>) =>
            data.append(...args).pipe(
              Effect.tap((result) =>
                Effect.sync(() => {
                  outcomes.push(result);
                }),
              ),
              Effect.tap(() => Deferred.succeed(appended, undefined)),
              Effect.tap(() => Deferred.await(gate)),
            ),
        };

        const first = yield* consume(session, gated, [projects, labels], 1).pipe(Effect.forkScoped);

        const messages = [
          begin,
          { tag: "insert", relation: relation(projects), new: { id: 1, name: "project" } } as const,
          {
            tag: "insert",
            relation: relation(labels, true),
            new: { id: 2, name: "label" },
          } as const,
          commit,
        ];

        for (const message of messages) yield* testFeed.offer(message);
        yield* Deferred.await(appended);
        expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
        yield* Fiber.interrupt(first);
        expect((yield* Streams.collect(data.address)).items).toHaveLength(2);

        const replay = yield* consume(
          session,
          {
            ...data,
            append: (...args) =>
              data.append(...args).pipe(
                Effect.tap((result) =>
                  Effect.sync(() => {
                    outcomes.push(result);
                  }),
                ),
              ),
          },
          [projects, labels],
          1,
        ).pipe(Effect.forkScoped);

        for (const message of messages) yield* testFeed.offer(message);
        expect(yield* Queue.take(testFeed.acknowledgements)).toBe("0/120");
        yield* Fiber.interrupt(replay);
        const events = (yield* Streams.collect(data.address)).items;
        expect(events).toHaveLength(2);
        expect(outcomes).toEqual(["appended", "duplicate"]);
        expect(
          DurableState.materialize(
            DurableState.materialized(data.address),
            events,
          ).rows.projects?.get("1"),
        ).toEqual({ id: 1, name: "project" });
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
});

test("non-sequence append conflicts fail rather than authorizing ACK", async () => {
  const conflict = new AppendConflict({
    id: StreamId.make("pg.changes"),
    message: "Content type conflict",
  });

  const error = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const feed = yield* ReplicationFeed;
        const testFeed = yield* TestFeed;
        const output = yield* CdcOutput;
        const data = yield* output.open([projects]);

        const consumer = yield* consume(
          yield* feed.connect("0/0"),
          { ...data, append: () => Effect.fail(conflict) },
          [projects],
          1,
        ).pipe(Effect.forkScoped);

        for (const message of [
          begin,
          { tag: "insert", relation: relation(projects), new: { id: 1 } } as const,
          commit,
        ])
          yield* testFeed.offer(message);
        const result = yield* Fiber.join(consumer).pipe(Effect.flip);
        expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);

        return result;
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

  expect(error).toEqual(conflict);
});

test("unsigned Postgres transaction IDs retain their provenance past int32 wrap", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const output = yield* CdcOutput;
      const data = yield* output.open([projects]);
      yield* consume(
        {
          events: Stream.fromIterable([
            { ...begin, xid: -1 },
            { tag: "insert", relation: relation(projects), new: { id: 1 } },
            commit,
          ]),
          acknowledge: () => Effect.void,
        },
        data,
        [projects],
        1,
      );
      expect((yield* Streams.collect(data.address)).items).toMatchObject([
        { headers: { txid: "4294967295" } },
      ]);
    }).pipe(
      Effect.provide(outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol()))),
    ),
  );
});

for (const [table, full] of [
  [projects, false],
  [labels, true],
] as const) {
  test(`${full ? "FULL" : "DEFAULT"} key changes delete the old row and upsert the new row in one append and ACK`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([table]);
          const testFeed = yield* TestFeed;
          const session = yield* (yield* ReplicationFeed).connect("0/0");
          const old = { id: 1, name: "original" };
          const value = { id: 2, name: "moved" };
          yield* data.append(
            "000000",
            DurableState.changes(data.address, {}, [DurableState.upsert(table.name, old)]),
          );
          const appends: Parameters<typeof data.append>[] = [];

          const consumer = yield* consume(
            session,
            {
              ...data,
              append: (...args) =>
                data.append(...args).pipe(
                  Effect.tap(() =>
                    Effect.sync(() => {
                      appends.push(args);
                    }),
                  ),
                ),
            },
            [table],
            1,
          ).pipe(Effect.forkScoped);

          for (const message of [
            begin,
            {
              tag: "update",
              relation: relation(table, full),
              key: full ? null : { id: 1 },
              old: full ? old : null,
              new: value,
            } as const,
            commit,
          ])
            yield* testFeed.offer(message);
          expect(yield* Queue.take(testFeed.acknowledgements)).toBe("0/120");
          expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
          yield* Fiber.interrupt(consumer);
          expect(appends).toHaveLength(1);
          expect(appends[0]?.[2]).toEqual(["delete", "update"]);

          const wire = (yield* Streams.collect(
            StreamAddress.json(data.address.id, { schema: Schema.Json }),
          )).items;

          expect(wire.slice(1)).toMatchObject([
            { headers: { operation: "delete" } },
            { headers: { operation: "update" } },
          ]);
          const events = (yield* Streams.collect(data.address)).items;
          expect(events).toHaveLength(3);
          expect(events.slice(1)).toMatchObject([
            { key: "1", headers: { operation: "delete", txid: "41" } },
            { key: "2", value, headers: { operation: "upsert", txid: "41" } },
          ]);
          expect(events[1]?.headers.offset).toBe(events[2]?.headers.offset);

          if (full) expect(events[1]).toMatchObject({ old_value: old });
          else expect(events[1]).not.toHaveProperty("old_value");
          expect([
            ...(DurableState.materialize(DurableState.materialized(data.address), events).rows[
              table.name
            ]?.values() ?? []),
          ]).toEqual([value]);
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
  });
}

for (const message of [
  { tag: "insert", relation: relation(projects), new: { id: "" } },
  { tag: "update", relation: relation(projects), key: null, old: null, new: { id: "" } },
  { tag: "update", relation: relation(projects), key: { id: "" }, old: null, new: { id: "valid" } },
  {
    tag: "update",
    relation: relation(projects, true),
    key: null,
    old: { id: "" },
    new: { id: "valid" },
  },
  { tag: "delete", relation: relation(projects), key: { id: "" }, old: null },
  { tag: "delete", relation: relation(projects, true), key: null, old: { id: "" } },
] as const) {
  test(`empty ${message.tag} key (${message.relation.replicaIdentity}, ${message.new?.id ?? "old"}) fails typed without append or ACK`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([projects]);
          const testFeed = yield* TestFeed;

          const consumer = yield* consume(
            yield* (yield* ReplicationFeed).connect("0/0"),
            data,
            [projects],
            1,
          ).pipe(Effect.forkScoped);

          for (const event of [begin, message, commit]) yield* testFeed.offer(event);
          const exit = yield* Fiber.await(consumer);
          expect(Exit.isFailure(exit)).toBe(true);

          if (Exit.isFailure(exit)) {
            expect(Cause.hasDies(exit.cause)).toBe(false);
            expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
              _tag: "UnsupportedKey",
            });
          }

          expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
          expect((yield* Streams.collect(data.address)).items).toHaveLength(0);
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
  });
}

for (const failMarker of [false, true]) {
  test(`truncate resets once and marks recovery before ACK (marker failure: ${failMarker})`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([projects, labels]);
          const feed = yield* TestFeed;
          const session = yield* (yield* ReplicationFeed).connect("0/0");
          let markers = 0;

          const consumer = yield* consume(session, data, [projects, labels], 1, {
            beforeResetAck: () =>
              Effect.sync(() => {
                markers++;
              }).pipe(
                Effect.andThen(
                  failMarker
                    ? Effect.fail(
                        new AppendConflict({ id: data.address.id, message: "marker failed" }),
                      )
                    : Effect.void,
                ),
              ),
          }).pipe(Effect.forkScoped);

          for (const message of [
            begin,
            { tag: "insert", relation: relation(projects), new: { id: 1 } } as const,
            {
              tag: "truncate",
              relations: [relation(labels, true)],
              cascade: false,
              restartIdentity: false,
            } satisfies Message,
            { tag: "insert", relation: relation(labels, true), new: { id: 2 } } as const,
            commit,
          ])
            yield* feed.offer(message);
          const exit = yield* Fiber.await(consumer);
          expect(markers).toBe(1);
          expect((yield* Streams.collect(data.address)).items).toMatchObject([
            { headers: { control: "reset", offset: "000001-0000000000000120-1-00000000" } },
          ]);
          expect(yield* Queue.size(feed.acknowledgements)).toBe(failMarker ? 0 : 1);

          if (failMarker) {
            expect(Exit.isFailure(exit)).toBe(true);

            if (Exit.isFailure(exit)) expect(Cause.hasDies(exit.cause)).toBe(false);
          } else expect(exit).toEqual(Exit.succeed(true));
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
  });
}

for (const policy of [
  "added",
  "dropped",
  "key-name",
  "key-type",
  "key-set",
  "toast-default",
  "toast-full",
  "toast-full-missing",
] as const) {
  test(`${policy} relation/TOAST policy through feed preserves append and ACK boundaries`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([projects]);
          const feed = yield* TestFeed;
          const full = policy.startsWith("toast-full");
          const rel = relation(projects, full);

          if (policy === "key-name") rel.columns[0]!.name = "other";

          if (policy === "key-type") rel.columns[0]!.typeOid = 25;

          if (policy === "key-set") rel.keyColumns.push("name");

          if (policy === "dropped") rel.columns = rel.columns.slice(0, 1);

          if (policy === "added") rel.columns.push({ ...rel.columns[1]!, name: "extra" });

          const fails =
            policy.startsWith("key-") ||
            policy === "toast-default" ||
            policy === "toast-full-missing";

          const consumer = yield* consume(
            yield* (yield* ReplicationFeed).connect("0/0"),
            data,
            [projects],
            1,
          ).pipe(Effect.forkScoped);

          for (const message of [
            begin,
            rel,
            {
              tag: "update",
              relation: rel,
              key: null,
              old: full && policy !== "toast-full-missing" ? { id: 1, name: "large" } : null,
              new: policy.startsWith("toast-")
                ? { id: 1, name: undefined }
                : policy === "dropped"
                  ? { id: 1 }
                  : { id: 1, name: "value", extra: policy === "added" ? "new" : null },
            } as const,
            commit,
          ])
            yield* feed.offer(message);

          if (fails) {
            const exit = yield* Fiber.await(consumer);
            expect(Exit.isFailure(exit)).toBe(true);

            if (Exit.isFailure(exit)) {
              expect(Cause.hasDies(exit.cause)).toBe(false);
              expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
                _tag: policy.startsWith("key-") ? "RelationChanged" : "UnchangedToast",
                table: "public.projects",
              });
            }

            expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
            expect((yield* Streams.collect(data.address)).items).toHaveLength(0);
          } else {
            expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
            yield* Fiber.interrupt(consumer);
            const events = (yield* Streams.collect(data.address)).items;
            expect(events).toHaveLength(1);
            expect(events[0]).toMatchObject({
              value: policy === "toast-full" ? { id: 1, name: "large" } : { id: 1 },
            });

            if (policy === "dropped") expect(events[0]).not.toHaveProperty("value.name");

            if (policy === "added") expect(events[0]).toHaveProperty("value.extra", "new");
          }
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
  });
}

for (const count of [2, 3]) {
  test(`transaction size ${count} with limit 2 ${count === 2 ? "commits" : "fails typed without append or ACK"}`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([projects]);
          const feed = yield* TestFeed;

          const consumer = yield* consume(
            yield* (yield* ReplicationFeed).connect("0/0"),
            data,
            [projects],
            1,
            { maxTransactionChanges: 2 },
          ).pipe(Effect.forkScoped);

          yield* feed.offer(begin);

          for (let id = 0; id < count; id++) {
            yield* feed.offer(relation(projects));
            yield* feed.offer({ tag: "insert", relation: relation(projects), new: { id } });
          }

          yield* feed.offer(commit);

          if (count === 2) {
            expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
            yield* Fiber.interrupt(consumer);
            expect((yield* Streams.collect(data.address)).items).toHaveLength(2);
          } else {
            const exit = yield* Fiber.await(consumer);
            expect(Exit.isFailure(exit)).toBe(true);

            if (Exit.isFailure(exit)) {
              expect(Cause.hasDies(exit.cause)).toBe(false);
              expect(Option.getOrThrow(Cause.findErrorOption(exit.cause))).toMatchObject({
                _tag: "TransactionTooLarge",
                limit: 2,
                txid: "41",
              });
            }

            expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
            expect((yield* Streams.collect(data.address)).items).toHaveLength(0);
          }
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
  });
}

test("keepalives advance idle WAL but hold at durable commits during transactions and library backlog", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const data = yield* (yield* CdcOutput).open([projects]);
        const feed = yield* TestFeed;

        const consumer = yield* consume(
          yield* (yield* ReplicationFeed).connect("0/10"),
          data,
          [projects],
          1,
        ).pipe(Effect.forkScoped);

        const heartbeat = (walEnd: string, caughtUp = true, respond = true) =>
          feed.offer({ tag: "keepalive", walEnd, caughtUp, respond });

        yield* heartbeat("0/20");
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/20");
        yield* heartbeat("0/500", false);
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/20");
        yield* feed.offer(begin);
        yield* heartbeat("0/500");
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/20");
        yield* feed.offer({ tag: "insert", relation: relation(projects), new: { id: 1 } });
        yield* heartbeat("0/500");
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/20");
        yield* feed.offer(commit);
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
        yield* heartbeat("0/500", true, false);
        yield* heartbeat("0/400");
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/400");
        yield* heartbeat("0/200");
        expect(yield* Queue.take(feed.acknowledgements)).toBe("0/400");
        expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
        yield* Fiber.interrupt(consumer);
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
});
