import { expect, test } from "bun:test";
import { AppendConflict, DurableState, MemoryStorage } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Array, Deferred, Effect, Fiber, Layer, Queue, Record, Stream } from "effect";
import { consume } from "../src/cdc.ts";
import { CdcOutput, outputLayer, type DataOutput } from "../src/output.ts";
import { ReplicationFeed, type Message } from "../src/replication.ts";
import { TestFeed, testFeedLayer } from "../src/testing.ts";
import { config, projects, labels, relation, begin, commit } from "./fixtures.ts";

const target = (data: DataOutput, name: string) => {
  const found = data.tableOutputs?.get(name);

  if (!found) throw new Error(`Missing table output: ${name}`);

  return found;
};

const messages: ReadonlyArray<Message> = [
  begin,
  { tag: "insert", relation: relation(projects), new: { id: 1, name: "project" } },
  { tag: "insert", relation: relation(labels, true), new: { id: 2, name: "label" } },
  commit,
];

for (const failure of [false, true]) {
  test(`table layout waits for every append before ACK (second append fails: ${failure})`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([projects, labels]);
          const feed = yield* TestFeed;
          const session = yield* (yield* ReplicationFeed).connect("0/0");
          const reached = yield* Deferred.make<void>();
          const release = yield* Deferred.make<void>();
          const targets = new Map(data.tableOutputs);
          const second = target(data, "labels");

          const conflict = new AppendConflict({
            id: second.address.id,
            message: "Content type conflict",
          });

          targets.set("labels", {
            ...second,
            append: (...args) =>
              Deferred.succeed(reached, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.andThen(failure ? Effect.fail(conflict) : second.append(...args)),
              ),
          });

          const consumer = yield* consume(
            session,
            { ...data, tableOutputs: targets },
            [projects, labels],
            1,
          ).pipe(Effect.forkScoped);

          for (const message of messages) yield* feed.offer(message);
          yield* Deferred.await(reached);
          expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
          expect((yield* Streams.collect(target(data, "projects").address)).items).toHaveLength(1);
          expect((yield* Streams.collect(second.address)).items).toHaveLength(0);
          yield* Deferred.succeed(release, undefined);

          if (failure) {
            expect(yield* Fiber.join(consumer).pipe(Effect.flip)).toEqual(conflict);
            expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
          } else {
            expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
            yield* Fiber.interrupt(consumer);
          }

          // Replay after a partial or fully durable transaction repairs only the missing stream.
          const outcomes: string[] = [];
          const replayTargets = new Map<string, DataOutput>();

          for (const [name, target] of data.tableOutputs ?? [])
            replayTargets.set(name, {
              ...target,
              append: (...args) =>
                target.append(...args).pipe(
                  Effect.tap((result) =>
                    Effect.sync(() => {
                      outcomes.push(`${name}:${result}`);
                    }),
                  ),
                ),
            });

          const replay = yield* consume(
            session,
            { ...data, tableOutputs: replayTargets },
            [projects, labels],
            1,
          ).pipe(Effect.forkScoped);

          for (const message of messages) yield* feed.offer(message);
          expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
          yield* Fiber.interrupt(replay);
          expect(outcomes).toEqual([
            "projects:duplicate",
            `labels:${failure ? "appended" : "duplicate"}`,
          ]);

          for (const [name, target] of data.tableOutputs ?? []) {
            const events = (yield* Streams.collect(target.address)).items;
            expect(events).toHaveLength(1);
            expect(events[0]?.headers.offset).toBe("000001-0000000000000120-1-00000000");
            expect([
              ...(DurableState.materialize(DurableState.materialized(target.address), events).rows[
                name
              ]?.values() ?? []),
            ]).toHaveLength(1);
          }
        }),
      ).pipe(
        Effect.timeout("5 seconds"),
        Effect.provide(
          Layer.merge(
            outputLayer({
              url: config.url,
              publication: config.publication,
              slot: config.slot,
              tables: config.tables,
              layout: "table",
            }).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
            testFeedLayer,
          ),
        ),
      ),
    );
  });
}

// Validation happens before fan-out, so poison in a later table cannot partially append.
for (const policy of [
  "empty-key",
  "toast",
  "relation",
  "limit",
  "key-change",
  "truncate",
] as const) {
  test(`table layout preserves ${policy} policy`, async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open([projects, labels]);
          const feed = yield* TestFeed;
          const session = yield* (yield* ReplicationFeed).connect("0/0");
          const rel = relation(labels);

          if (policy === "relation")
            rel.columns = Array.map(rel.columns, (column, index) =>
              index === 0 ? { ...column, typeOid: 25 } : column,
            );

          const change: Message =
            policy === "truncate"
              ? { tag: "truncate", relations: [rel], cascade: false, restartIdentity: false }
              : {
                  tag: "update",
                  relation: rel,
                  key: { id: 2 },
                  old: null,
                  new: {
                    id: policy === "empty-key" ? "" : 3,
                    name: policy === "toast" ? undefined : "changed",
                  },
                };

          const consumer = yield* consume(session, data, [projects, labels], 1, {
            maxTransactionChanges: policy === "limit" ? 1 : 10,
          }).pipe(Effect.forkScoped);

          for (const message of [
            begin,
            { tag: "insert", relation: relation(projects), new: { id: 1 } } satisfies Message,
            change,
            commit,
          ])
            yield* feed.offer(message);
          const success = policy === "key-change" || policy === "truncate";

          if (success) {
            expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
            yield* Fiber.interrupt(consumer);
          } else {
            const error = yield* Fiber.join(consumer).pipe(Effect.flip);
            expect(error).toMatchObject({
              _tag: {
                "empty-key": "UnsupportedKey",
                toast: "UnchangedToast",
                relation: "RelationChanged",
                limit: "TransactionTooLarge",
              }[policy],
            });
            expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
          }

          const projectEvents = (yield* Streams.collect(target(data, "projects").address)).items;
          const labelEvents = (yield* Streams.collect(target(data, "labels").address)).items;
          expect(projectEvents).toHaveLength(success ? 1 : 0);
          expect(labelEvents).toHaveLength(success ? (policy === "key-change" ? 2 : 1) : 0);

          if (policy === "key-change")
            expect(labelEvents).toMatchObject([
              { key: "2", headers: { operation: "delete" } },
              { key: "3", headers: { operation: "upsert" } },
            ]);

          if (policy === "truncate")
            expect(labelEvents).toMatchObject([{ headers: { control: "reset" } }]);
        }),
      ).pipe(
        Effect.timeout("5 seconds"),
        Effect.provide(
          Layer.merge(
            outputLayer({
              url: config.url,
              publication: config.publication,
              slot: config.slot,
              tables: config.tables,
              layout: "table",
            }).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
            testFeedLayer,
          ),
        ),
      ),
    );
  });
}

test("table stream ids keep schema and prefix while collections keep their existing names", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const audit = { ...labels, schema: "audit" };
      const data = yield* (yield* CdcOutput).open([projects, audit]);
      expect(String(target(data, "projects").address.id)).toBe("source.public.projects");
      expect(String(target(data, "audit.labels").address.id)).toBe("source.audit.labels");
      expect(Record.keys(target(data, "audit.labels").address.collections)).toEqual([
        "audit.labels",
      ]);
      yield* consume(
        {
          events: Stream.fromIterable([
            begin,
            { tag: "insert", relation: relation(audit), new: { id: 9 } },
            commit,
          ]),
          acknowledge: () => Effect.void,
        },
        data,
        [projects, audit],
        1,
      );
      expect((yield* Streams.collect(target(data, "projects").address)).items).toHaveLength(0);
      expect((yield* Streams.collect(target(data, "audit.labels").address)).items).toMatchObject([
        { type: "audit.labels", key: "9" },
      ]);
    }).pipe(
      Effect.provide(
        outputLayer({
          url: config.url,
          publication: config.publication,
          slot: config.slot,
          tables: config.tables,
          prefix: "source",
          layout: "table",
        }).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
      ),
    ),
  );
});
