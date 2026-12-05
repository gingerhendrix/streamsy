/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and test feed. */
import { expect, it } from "@effect/vitest";
import { AppendConflict, DurableState, StreamId } from "@streamsy/core";
import { Cause, Deferred, Effect, Exit, Fiber, Layer, Option, Queue, Stream } from "effect";
import { consume, type ConsumeOptions } from "../src/consume.ts";
import { CdcOutput, type DataOutput } from "../src/output.ts";
import { ReplicationFeed, type Message } from "../src/replication.ts";
import { TestFeed, testFeedLayer } from "./support/feed.ts";
import {
  begin,
  commit,
  events,
  labels,
  materialize,
  memoryOutput,
  projects,
  relation,
  wire,
} from "./support/fixtures.ts";

const defaults: ConsumeOptions = { maxTransactionChanges: 100000 };

const host = Layer.merge(memoryOutput, testFeedLayer);

const failureOf = <A, E>(exit: Exit.Exit<A, E>) => {
  expect(Exit.isFailure(exit)).toBe(true);

  if (!Exit.isFailure(exit)) return undefined;
  expect(Cause.hasDies(exit.cause)).toBe(false);

  return Option.getOrThrow(Cause.findErrorOption(exit.cause));
};

it.effect(
  "crash after durable append before ACK redelivers through the bounded test feed without adding rows",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const data = yield* (yield* CdcOutput).open;
        const feed = yield* ReplicationFeed;
        const testFeed = yield* TestFeed;
        const session = yield* feed.connect("0/0");
        const appended = yield* Deferred.make<void>();
        const gate = yield* Deferred.make<void>();
        const outcomes: string[] = [];

        const recorded = (extra: Effect.Effect<void> = Effect.void): DataOutput => ({
          ...data,
          append: (seq, items) =>
            data.append(seq, items).pipe(
              Effect.tap((result) =>
                Effect.sync(() => {
                  outcomes.push(result);
                }),
              ),
              Effect.tap(() => extra),
            ),
        });

        const first = yield* consume(
          session,
          recorded(
            Deferred.succeed(appended, undefined).pipe(Effect.andThen(Deferred.await(gate))),
          ),
          [projects, labels],
          1,
          defaults,
        ).pipe(Effect.forkScoped);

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
        expect(yield* events).toHaveLength(2);

        const replay = yield* consume(session, recorded(), [projects, labels], 1, defaults).pipe(
          Effect.forkScoped,
        );

        for (const message of messages) yield* testFeed.offer(message);
        expect(yield* Queue.take(testFeed.acknowledgements)).toBe("0/120");
        yield* Fiber.interrupt(replay);
        const items = yield* events;
        expect(items).toHaveLength(2);
        expect(outcomes).toEqual(["appended", "duplicate"]);
        expect(materialize(items).rows.projects?.get("1")).toEqual({ id: 1, name: "project" });
      }),
    ).pipe(Effect.provide(host)),
);

for (const reason of [undefined, "content-type"] as const) {
  it.effect(
    `an append conflict with reason ${reason ?? "none"} fails rather than authorizing ACK`,
    () => {
      const id = StreamId.make("pg/changes");
      const text = "Sequence conflict";

      const conflict =
        reason === undefined
          ? new AppendConflict({ id, message: text })
          : new AppendConflict({ id, reason, message: text });

      return Effect.scoped(
        Effect.gen(function* () {
          const feed = yield* ReplicationFeed;
          const testFeed = yield* TestFeed;
          const data = yield* (yield* CdcOutput).open;

          const consumer = yield* consume(
            yield* feed.connect("0/0"),
            { ...data, append: () => Effect.fail(conflict) },
            [projects],
            1,
            defaults,
          ).pipe(Effect.forkScoped);

          for (const message of [
            begin,
            { tag: "insert", relation: relation(projects), new: { id: 1 } } as const,
            commit,
          ])
            yield* testFeed.offer(message);
          expect(failureOf(yield* Fiber.await(consumer))).toBe(conflict);
          expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
        }),
      ).pipe(Effect.provide(host));
    },
  );
}

it.effect("unsigned Postgres transaction IDs and commit timestamps reach the change headers", () =>
  Effect.gen(function* () {
    const data = yield* (yield* CdcOutput).open;
    const committed: string[] = [];
    yield* consume(
      {
        events: Stream.fromIterable<Message>([
          { ...begin, xid: -1 },
          { tag: "insert", relation: relation(projects), new: { id: 1 } },
          commit,
        ]),
        acknowledge: () => Effect.void,
      },
      data,
      [projects],
      1,
      {
        ...defaults,
        onCommit: (lsn) =>
          Effect.sync(() => {
            committed.push(lsn);
          }),
      },
    );
    expect(yield* events).toMatchObject([
      { headers: { txid: "4294967295", timestamp: "2023-11-14T22:13:20.000Z" } },
    ]);
    expect(committed).toEqual(["0/120"]);
  }).pipe(Effect.provide(memoryOutput)),
);

it.effect("inserts and updates are upserts on the wire, and deletes stay deletes", () =>
  Effect.gen(function* () {
    const data = yield* (yield* CdcOutput).open;
    yield* consume(
      {
        events: Stream.fromIterable<Message>([
          begin,
          { tag: "insert", relation: relation(projects), new: { id: 1, name: "new" } },
          {
            tag: "update",
            relation: relation(projects),
            key: null,
            old: null,
            new: { id: 1, name: "changed" },
          },
          { tag: "delete", relation: relation(projects), key: { id: 1 }, old: null },
          commit,
        ]),
        acknowledge: () => Effect.void,
      },
      data,
      [projects],
      1,
      defaults,
    );
    expect(yield* wire).toMatchObject([
      {
        type: "projects",
        key: "1",
        value: { id: 1, name: "new" },
        headers: { operation: "upsert" },
      },
      {
        type: "projects",
        key: "1",
        value: { id: 1, name: "changed" },
        headers: { operation: "upsert" },
      },
      { type: "projects", key: "1", headers: { operation: "delete" } },
    ]);
  }).pipe(Effect.provide(memoryOutput)),
);

for (const [table, full] of [
  [projects, false],
  [labels, true],
] as const) {
  it.effect(
    `${full ? "FULL" : "DEFAULT"} key changes delete the old row and upsert the new row in one append and ACK`,
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open;
          const testFeed = yield* TestFeed;
          const session = yield* (yield* ReplicationFeed).connect("0/0");
          const old = { id: 1, name: "original" };
          const value = { id: 2, name: "moved" };
          yield* data.append(
            "000000",
            DurableState.changes(data.address, [DurableState.upsert(table.collection, old)]),
          );
          const appends: string[] = [];

          const consumer = yield* consume(
            session,
            {
              ...data,
              append: (seq, items) =>
                data.append(seq, items).pipe(
                  Effect.tap(() =>
                    Effect.sync(() => {
                      appends.push(seq);
                    }),
                  ),
                ),
            },
            [table],
            1,
            defaults,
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
          expect((yield* wire).slice(1)).toMatchObject([
            { key: "1", headers: { operation: "delete", txid: "41" } },
            { key: "2", value, headers: { operation: "upsert", txid: "41" } },
          ]);
          const items = yield* events;
          expect(items).toHaveLength(3);
          // The changes carry the Postgres xid as txid, so the source position is not on them.
          expect(items[1]?.headers).not.toHaveProperty("offset");
          expect(items[2]?.headers).not.toHaveProperty("offset");

          if (full) expect(items[1]).toMatchObject({ old_value: old });
          else expect(items[1]).not.toHaveProperty("old_value");
          const rows = materialize(items).rows;
          expect([...((full ? rows.labels : rows.projects)?.values() ?? [])]).toEqual([value]);
        }),
      ).pipe(Effect.provide(host)),
  );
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
  it.effect(
    `empty ${message.tag} key (${message.relation.replicaIdentity}, ${message.new?.id ?? "old"}) fails typed without append or ACK`,
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open;
          const testFeed = yield* TestFeed;

          const consumer = yield* consume(
            yield* (yield* ReplicationFeed).connect("0/0"),
            data,
            [projects],
            1,
            defaults,
          ).pipe(Effect.forkScoped);

          for (const event of [begin, message, commit]) yield* testFeed.offer(event);
          expect(failureOf(yield* Fiber.await(consumer))).toMatchObject({
            _tag: "UnsupportedKey",
          });
          expect(yield* Queue.size(testFeed.acknowledgements)).toBe(0);
          expect(yield* events).toHaveLength(0);
        }),
      ).pipe(Effect.provide(host)),
  );
}

for (const failMarker of [false, true]) {
  it.effect(
    `truncate resets once and marks recovery before ACK (marker failure: ${failMarker})`,
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open;
          const feed = yield* TestFeed;
          const session = yield* (yield* ReplicationFeed).connect("0/0");
          let markers = 0;

          const consumer = yield* consume(session, data, [projects, labels], 1, {
            ...defaults,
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
          expect(yield* events).toEqual([{ headers: { control: "reset" } }]);
          expect(yield* Queue.size(feed.acknowledgements)).toBe(failMarker ? 0 : 1);

          if (failMarker) failureOf(exit);
          else expect(exit).toEqual(Exit.succeed(true));
        }),
      ).pipe(Effect.provide(host)),
  );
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
  it.effect(
    `${policy} relation/TOAST policy through feed preserves append and ACK boundaries`,
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open;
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
            defaults,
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
            } satisfies Message,
            commit,
          ])
            yield* feed.offer(message);

          if (fails) {
            expect(failureOf(yield* Fiber.await(consumer))).toMatchObject({
              _tag: policy.startsWith("key-") ? "RelationChanged" : "UnchangedToast",
              table: "public.projects",
            });
            expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
            expect(yield* events).toHaveLength(0);
          } else {
            expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
            yield* Fiber.interrupt(consumer);
            const items = yield* events;
            expect(items).toHaveLength(1);
            expect(items[0]).toMatchObject({
              value: policy === "toast-full" ? { id: 1, name: "large" } : { id: 1 },
            });

            if (policy === "dropped") expect(items[0]).not.toHaveProperty("value.name");

            if (policy === "added") expect(items[0]).toHaveProperty("value.extra", "new");
          }
        }),
      ).pipe(Effect.provide(host)),
  );
}

for (const count of [2, 3]) {
  it.effect(
    `transaction size ${count} with limit 2 ${count === 2 ? "commits" : "fails typed without append or ACK"}`,
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const data = yield* (yield* CdcOutput).open;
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
            expect(yield* events).toHaveLength(2);
          } else {
            expect(failureOf(yield* Fiber.await(consumer))).toMatchObject({
              _tag: "TransactionTooLarge",
              limit: 2,
              txid: "41",
            });
            expect(yield* Queue.size(feed.acknowledgements)).toBe(0);
            expect(yield* events).toHaveLength(0);
          }
        }),
      ).pipe(Effect.provide(host)),
  );
}

it.effect("a commit with no mapped change appends nothing and still ACKs", () =>
  Effect.gen(function* () {
    const data = yield* (yield* CdcOutput).open;
    const acknowledged: string[] = [];
    yield* consume(
      {
        events: Stream.fromIterable<Message>([begin, relation(projects), commit]),
        acknowledge: (lsn) =>
          Effect.sync(() => {
            acknowledged.push(lsn);
          }),
      },
      data,
      [projects],
      1,
      defaults,
    );
    expect(acknowledged).toEqual(["0/120"]);
    expect(yield* events).toHaveLength(0);
  }).pipe(Effect.provide(memoryOutput)),
);

it.effect(
  "keepalives advance idle WAL but hold at durable commits during transactions and library backlog",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const data = yield* (yield* CdcOutput).open;
        const feed = yield* TestFeed;

        const consumer = yield* consume(
          yield* (yield* ReplicationFeed).connect("0/10"),
          data,
          [projects],
          1,
          defaults,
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
    ).pipe(Effect.provide(host)),
);
