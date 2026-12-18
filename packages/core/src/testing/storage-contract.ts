/* oxlint-disable typescript/no-misused-spread -- StreamRecord is a Schema.Struct plain data record. */
/** Executable Bun edge: a fresh scoped Layer and virtual clock for every case. */
import { SqlError } from "effect/sql";
import { describe, expect, it } from "vitest";
import {
  Array,
  Predicate,
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Match,
  Option,
  Order,
  PubSub,
  Queue,
  Record,
  Stream,
  Scope,
} from "effect";
import { TestClock } from "effect/testing";
import {
  ProducerId,
  StreamId,
  type ChangeSnapshot,
  type StreamRecord,
  type StreamsyOffset,
} from "../schema/index.ts";
import { ZERO_OFFSET, headOffset, next } from "../offset/index.ts";
import { StorageOwner, type StorageOwnerApi } from "../storage/owner.ts";
import { ownerParts } from "../internal/storage-owner.ts";
import type { StorageFault } from "../fault.ts";
import type { StorageCapabilities } from "../storage/capabilities.ts";
import {
  HeadMessages,
  MutationRejected,
  type HeadMessage,
  type MutationApplied,
  type Operation,
} from "../storage/mutation.ts";
import type { OwnerRecordsApi } from "../internal/owner-records.ts";
import type { CommitHooksApi } from "../internal/commit-hooks.ts";
import type { ProjectionMarksApi } from "../internal/projection-marks.ts";

import {
  projectionMarksContract,
  projectionMarksTransactionContract,
} from "./projection-marks-contract.ts";

export interface StorageContractOptions {
  readonly name: string;
  readonly layer: Layer.Layer<StorageOwner>;
  readonly expected: StorageCapabilities;
  /**
   * Run the cases for the owner's transaction, and for the internal owner records,
   * commit hooks and projection marks that projections need.
   */
  readonly ownerRecords?: boolean;
}

/** The stream storage of the owner in context. */
const Storage = Effect.map(Effect.service(StorageOwner), (owner) => ownerParts(owner).storage);

const id = StreamId.make("s");

const child = StreamId.make("child");

const producerId = ProducerId.make("p");

const one = next(ZERO_OFFSET);

const two = next(one);

const encode = (text: string) => new TextEncoder().encode(text);

const record = (streamId = id) =>
  ({
    id: streamId,
    config: { contentType: "text/plain", createdAt: 0 },
    lifecycle: { closed: false, softDeleted: false },
    currentOffset: ZERO_OFFSET,
  }) satisfies StreamRecord;

const create = (value: StreamRecord = record()): Operation => ({
  _tag: "Create",
  record: value,
  initialMessages: [],
});

const append = (extra: Partial<Extract<Operation, { _tag: "Append" }>> = {}): Operation => ({
  _tag: "Append",
  streamId: id,
  messages: [{ offset: one, data: encode("a"), timestamp: 0 }],
  patch: { currentOffset: one },
  ...extra,
});

const remove = (streamId = id): Operation => ({ _tag: "Delete", streamId, reason: "delete" });

const mutate = Effect.fn("Contract.mutate")(function* (operation: Operation) {
  const storage = yield* Storage;

  return yield* storage.mutate({ operations: [operation] });
});

function applied(out: MutationApplied, tag: string) {
  expect(out).toMatchObject({ _tag: "Applied" });
  expect(out.results[0]).toMatchObject({ _tag: tag });
}

function rejected(out: MutationRejected | StorageFault, reason: MutationRejected["reason"]) {
  expect(out).toBeInstanceOf(MutationRejected);
  expect(out).toMatchObject({ _tag: "MutationRejected", reason });
}

const current = Effect.gen(function* () {
  const storage = yield* Storage;

  return Option.getOrThrow(yield* storage.record(id));
});

const fork = Effect.fn("Contract.fork")(function* (
  sourceId = id,
  childId = child,
  boundary?: import("../schema/index.ts").StreamsyOffset,
) {
  const storage = yield* Storage;
  const source = Option.getOrThrow(yield* storage.record(sourceId));
  const forkOffset = boundary ?? source.currentOffset;

  const messages =
    storage.capabilities.fork === "copy"
      ? yield* storage.messages(sourceId, { until: forkOffset })
      : [];

  const operation: Extract<Operation, { _tag: "Create" }> = {
    _tag: "Create",
    record: {
      ...record(childId),
      currentOffset: forkOffset,
      lifecycle: {
        closed: false,
        softDeleted: false,
        forkedFrom: sourceId,
        forkOffset,
      },
    },
    initialMessages: messages,
  };

  return yield* mutate(
    storage.capabilities.fork === "chain"
      ? { ...operation, forkSource: { id: sourceId, liveAtOffset: forkOffset } }
      : operation,
  );
});

/** The offset of appended message `n`, from 1. */
const at = (n: number): StreamsyOffset => {
  let offset = ZERO_OFFSET;

  for (let i = 0; i < n; i++) offset = next(offset);

  return offset;
};

const copy = (offset: StreamsyOffset) => HeadMessages.Copy({ offset });

const write = (text: string) => HeadMessages.Write({ data: encode(text) });

const replace = (
  through: StreamsyOffset,
  head: ReadonlyArray<HeadMessage>,
  {
    createdAt = 0,
    ...expected
  }: { readonly createdAt?: number; readonly expectedHorizon?: StreamsyOffset } = {},
): Operation => ({
  ...expected,
  _tag: "ReplacePrefix",
  streamId: id,
  through,
  expectedCreatedAt: createdAt,
  head,
});

/** Append one message for each text, from offset 1. Message `n` has append time `n * 10`. */
const fill = (texts: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    yield* mutate(create());
    let offset = ZERO_OFFSET;

    const messages = Array.map(texts, (text, index) => ({
      offset: (offset = next(offset)),
      data: encode(text),
      timestamp: (index + 1) * 10,
    }));

    yield* mutate(append({ messages, patch: { currentOffset: offset } }));
  });

/** The stored messages as offset, append time and text. */
const stored = (streamId = id) =>
  Effect.gen(function* () {
    const storage = yield* Storage;

    return Array.map(
      yield* storage.messages(streamId, {}),
      ({ offset, timestamp, data }) => [offset, timestamp, new TextDecoder().decode(data)] as const,
    );
  });

/** Texts that a JSON parser in SQL refuses or changes. A copy must not touch them. */
const awkward = [
  `{"key":"q\\"uote\\\\"}`,
  `{"key":"\\u0000\\u0001"}`,
  `{"key":"\\ud800"}`,
  `{"key":"😀 é e\u0301"}`,
  `{ "n": 1e21, "z": 12345678901234567890, "n": 1.50 }`,
  "\u0000 raw control \u0007",
];

const observe = Effect.gen(function* () {
  const storage = yield* Storage;
  const queue = yield* Queue.unbounded<ChangeSnapshot>();
  const ready = yield* Deferred.make<void>();

  const fiber = yield* storage.changes(id).pipe(
    Stream.runForEach((value) =>
      Effect.gen(function* () {
        yield* Queue.offer(queue, value);
        yield* Deferred.succeed(ready, undefined);
      }),
    ),
    Effect.forkScoped,
  );

  yield* Deferred.await(ready);
  const initial = yield* Queue.take(queue);

  return { queue, fiber, initial };
});

const tick = TestClock.adjust(25);

export const StorageContract = {
  run(options: StorageContractOptions): void {
    describe(options.name, () => {
      const test = (
        name: string,
        body: Effect.Effect<
          unknown,
          MutationRejected | StorageFault | MutationApplied,
          StorageOwner | TestClock.TestClock | import("effect").Scope.Scope
        >,
        enabled = true,
        reason = "capability unavailable",
      ) => {
        if (!enabled) {
          it.skip(`${name} — ${reason}`, () => {});

          return;
        }

        it(name, () =>
          expect(
            Effect.gen(function* () {
              const context = yield* Layer.build(
                options.layer.pipe(Layer.provideMerge(TestClock.layer())),
              );

              const storage = ownerParts(Context.get(context, StorageOwner)).storage;
              expect(storage.capabilities).toEqual(options.expected);
              yield* body.pipe(Effect.provide(context));
            }).pipe(Effect.scoped, Effect.runPromiseExit),
          ).resolves.toMatchObject({ _tag: "Success" }),
        );
      };

      const recordsTest = (
        name: string,
        body: (owner: {
          readonly boundary: StorageOwnerApi;
          readonly records: OwnerRecordsApi;
          readonly hooks: CommitHooksApi;
          readonly marks: ProjectionMarksApi;
        }) => Effect.Effect<
          unknown,
          MutationRejected | StorageFault | SqlError.SqlError,
          StorageOwner | import("effect").Scope.Scope
        >,
      ) => {
        if (options.ownerRecords !== true) {
          it.skip(`${name} — owner records not provided`, () => {});

          return;
        }

        it(name, () =>
          expect(
            Effect.gen(function* () {
              const context = yield* Layer.build(options.layer);
              const boundary = Context.get(context, StorageOwner);
              const { records, hooks, marks } = ownerParts(boundary);
              yield* body({ boundary, records, hooks, marks }).pipe(Effect.provide(context));
            }).pipe(Effect.scoped, Effect.runPromiseExit),
          ).resolves.toMatchObject({ _tag: "Success" }),
        );
      };

      // Runtime conversion is confined to this exported test runner.
      recordsTest("R1 owner records write, overwrite, read and remove by key", ({ records }) =>
        Effect.gen(function* () {
          expect(yield* records.read("a")).toEqual(Option.none());
          yield* records.write("a", "1");
          yield* records.write("b", "2");
          yield* records.write("a", "3");
          expect(yield* records.read("a")).toEqual(Option.some("3"));
          expect(yield* records.read("b")).toEqual(Option.some("2"));
          yield* records.remove("a");
          yield* records.remove("absent");
          expect(yield* records.read("a")).toEqual(Option.none());
          expect(yield* records.read("b")).toEqual(Option.some("2"));
        }),
      );
      recordsTest(
        "R2 owner records and stream writes commit or roll back together",
        ({ boundary, records }) =>
          Effect.gen(function* () {
            const storage = yield* Storage;

            const both = boundary.withTransaction(
              Effect.gen(function* () {
                yield* mutate(create());
                yield* records.write("checkpoint", "1");
                expect(yield* records.read("checkpoint")).toEqual(Option.some("1"));
              }),
            );

            const failed = yield* Effect.exit(
              boundary.withTransaction(Effect.andThen(both, Effect.fail("rollback"))),
            );

            expect(Exit.isFailure(failed)).toBe(true);
            expect(yield* records.read("checkpoint")).toEqual(Option.none());
            expect(yield* storage.record(id)).toEqual(Option.none());
            yield* both;
            expect(yield* records.read("checkpoint")).toEqual(Option.some("1"));
            expect(Option.isSome(yield* storage.record(id))).toBe(true);
          }),
      );
      recordsTest(
        "R3 committed reports a transaction's ids after its commit and nothing after a rollback",
        ({ boundary }) =>
          Effect.gen(function* () {
            const storage = yield* Storage;
            const other = StreamId.make("other");
            const committed = yield* storage.committed;

            const failed = yield* Effect.exit(
              boundary.withTransaction(Effect.andThen(mutate(create()), Effect.fail("rollback"))),
            );

            expect(Exit.isFailure(failed)).toBe(true);
            expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([]);

            yield* boundary.withTransaction(
              Effect.gen(function* () {
                yield* mutate(create());
                yield* mutate(create(record(other)));
                // Nothing shows before the commit.
                expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([]);
              }),
            );
            expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([[id, other]]);
          }),
      );
      recordsTest(
        "R4 owner record keys of any length stay distinct, inside and outside a transaction",
        ({ boundary, records }) =>
          Effect.gen(function* () {
            // MySQL keeps 512 characters of a key, so the two keys share every kept character.
            const shared = "k".repeat(600);
            const first = `${shared}-first`;
            const second = `${shared}-second`;

            yield* records.write(first, "1");
            yield* boundary.withTransaction(
              Effect.gen(function* () {
                expect(yield* records.read(second)).toEqual(Option.none());
                yield* records.write(second, "2");
              }),
            );
            expect(yield* records.read(first)).toEqual(Option.some("1"));
            expect(yield* records.read(second)).toEqual(Option.some("2"));
            yield* records.remove(first);
            expect(yield* records.read(first)).toEqual(Option.none());
            expect(yield* records.read(second)).toEqual(Option.some("2"));
          }),
      );
      recordsTest(
        "R5 commit hooks see the ids of create, append, delete and expiry before the commit",
        ({ boundary, hooks, records }) =>
          Effect.gen(function* () {
            const storage = yield* Storage;
            const committed = yield* storage.committed;
            const seen: Array<ReadonlyArray<StreamId>> = [];
            const published: Array<ReadonlyArray<StreamId>> = [];
            const expiring = StreamId.make("expiring");
            const scope = yield* Scope.fork(yield* Scope.Scope);

            yield* hooks
              .beforeCommit((ids) =>
                Effect.gen(function* () {
                  // Every earlier commit has published, and this one has not.
                  published.push(...(yield* PubSub.takeUpTo(committed, Infinity)));
                  expect(published).toHaveLength(seen.length);
                  seen.push([...ids]);
                }),
              )
              .pipe(Scope.provide(scope));

            yield* mutate(create());
            yield* mutate(append());
            // A rejected mutation runs no hook.
            expect(Exit.isFailure(yield* Effect.exit(mutate(create())))).toBe(true);
            yield* mutate(remove());
            yield* mutate(
              create({
                ...record(expiring),
                lifecycle: { closed: false, softDeleted: false, expiresAtMs: 100 },
              }),
            );
            yield* mutate({
              _tag: "Delete",
              streamId: expiring,
              reason: "expiry",
              expectedExpiresAtMs: 100,
            });
            // A transaction with no stream writes runs no hook.
            yield* boundary.withTransaction(records.write("only-records", "1"));
            expect(seen).toEqual([[id], [id], [id], [expiring], [expiring]]);

            // One hook call for each outer transaction, with all of its ids.
            const other = StreamId.make("other");
            yield* boundary.withTransaction(
              Effect.andThen(mutate(create(record(other))), mutate(create(record(child)))),
            );
            expect(seen[5]).toEqual([other, child]);

            // The scope removes the hook.
            yield* Scope.close(scope, Exit.void);
            yield* mutate(remove(other));
            expect(seen).toHaveLength(6);
          }),
      );
      recordsTest(
        "R6 a hook's writes join the transaction and a hook failure rolls the write back",
        ({ hooks, records }) =>
          Effect.gen(function* () {
            const storage = yield* Storage;
            let fail = false;

            yield* hooks.beforeCommit((ids) =>
              fail
                ? Effect.fail(
                    new SqlError.SqlError({
                      reason: new SqlError.UnknownError({ cause: "hook", message: "hook failed" }),
                    }),
                  )
                : Effect.orDie(records.write("hooked", Array.join([...ids], ","))),
            );

            yield* mutate(create());
            expect(yield* records.read("hooked")).toEqual(Option.some(id));

            fail = true;
            const committed = yield* storage.committed;
            // SQL hosts fail the write. The memory host turns the failure into a defect.
            expect(Exit.isFailure(yield* Effect.exit(mutate(append())))).toBe(true);
            expect((yield* current).currentOffset).toBe(ZERO_OFFSET);
            expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([]);
          }),
      );
      recordsTest(
        "R7c retry selects failed marks, preserves attempts and seq, and rolls back",
        ({ boundary, marks }) =>
          Effect.gen(function* () {
            expect(yield* marks.retry("retry")).toBe(0);
            yield* Effect.orDie(marks.mark("retry", ["fresh", "a", "b"]));
            yield* Effect.orDie(marks.mark("retry", ["a"]));
            yield* marks.fail("retry", "a", {
              attempts: 3,
              dueAt: Option.some(10_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            yield* marks.fail("retry", "b", {
              attempts: 1,
              dueAt: Option.some(20_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            yield* marks.fail("other", "a", {
              attempts: 2,
              dueAt: Option.some(30_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            expect(yield* marks.retry("retry", "absent")).toBe(0);
            expect(yield* marks.retry("retry", "fresh")).toBe(0);
            expect(yield* marks.retry("retry", "a")).toBe(1);
            expect((yield* marks.read("retry", ["a"])).get("a")).toEqual({
              params: "a",
              seq: 2,
              attempts: 3,
              dueAt: 0,
              wakeAt: Option.none(),
              stopped: false,
              failure: Option.some({ at: 1, reason: Option.none(), message: "failed" }),
            });

            const failed = yield* Effect.exit(
              boundary.withTransaction(
                marks.retry("retry").pipe(Effect.andThen(Effect.fail("rollback"))),
              ),
            );

            expect(Exit.isFailure(failed)).toBe(true);
            expect((yield* marks.read("retry", ["b"])).get("b")?.dueAt).toBe(20_000);
            expect(yield* marks.retry("retry")).toBe(1);
            expect(yield* marks.retry("retry")).toBe(0);
            expect((yield* marks.failed("retry", 1_000)).length).toBe(2);
            expect((yield* marks.read("other", ["a"])).get("a")?.dueAt).toBe(30_000);
          }),
      );
      recordsTest(
        "R7 projection marks raise seq, clear by seq, fail, and list due marks in order",
        ({ marks }) =>
          Effect.gen(function* () {
            expect(yield* marks.nextDue("p")).toEqual(Option.none());

            yield* Effect.orDie(marks.mark("p", ["a", "b"]));
            yield* Effect.orDie(marks.mark("p", ["a"]));
            yield* Effect.orDie(marks.mark("q", ["a"]));
            const read = yield* marks.read("p", ["a", "b", "absent"]);
            expect(Array.sort([...read.keys()], Order.String)).toEqual(["a", "b"]);
            expect(read.get("a")).toEqual({
              params: "a",
              seq: 2,
              attempts: 0,
              dueAt: 0,
              wakeAt: Option.none(),
              stopped: false,
              failure: Option.none(),
            });
            expect(read.get("b")).toEqual({
              params: "b",
              seq: 1,
              attempts: 0,
              dueAt: 0,
              wakeAt: Option.none(),
              stopped: false,
              failure: Option.none(),
            });
            expect(yield* marks.nextDue("p")).toEqual(Option.some(0));

            // A clear with an old seq keeps the row. The current seq deletes it.
            yield* marks.clear("p", "a", 1);
            expect((yield* marks.read("p", ["a"])).get("a")?.seq).toBe(2);
            yield* marks.clear("p", "a", 2);
            expect((yield* marks.read("p", ["a"])).size).toBe(0);
            // Another projection's mark with the same params is separate.
            expect((yield* marks.read("q", ["a"])).get("a")?.seq).toBe(1);

            // A failure sets attempts and due time. A later mark keeps the failure and deadline.
            yield* marks.fail("p", "b", {
              attempts: 1,
              dueAt: Option.some(5_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            yield* Effect.orDie(marks.mark("p", ["b"]));
            expect((yield* marks.read("p", ["b"])).get("b")).toEqual({
              params: "b",
              seq: 2,
              attempts: 1,
              dueAt: 5_000,
              wakeAt: Option.none(),
              stopped: false,
              failure: Option.some({ at: 1, reason: Option.none(), message: "failed" }),
            });
            expect((yield* marks.failed("p", 1_000)).length).toBe(1);
            expect(yield* marks.nextDue("p")).toEqual(Option.some(5_000));
            // A failure of an absent mark inserts it.
            yield* marks.fail("p", "c", {
              attempts: 2,
              dueAt: Option.some(3_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            expect((yield* marks.failed("p", 1_000)).length).toBe(2);

            // Due marks come earliest first, then by params, up to the limit.
            yield* Effect.orDie(marks.mark("p", ["e", "d"]));
            expect(Array.map(yield* marks.due("p", 4_000, 10), (row) => row.params)).toEqual([
              "d",
              "e",
              "c",
            ]);
            expect(Array.map(yield* marks.due("p", 10_000, 2), (row) => row.params)).toEqual([
              "d",
              "e",
            ]);
            expect(Array.map(yield* marks.due("p", 10_000, 10), (row) => row.params)).toEqual([
              "d",
              "e",
              "c",
              "b",
            ]);

            yield* marks.remove("p", "b");
            yield* marks.remove("p", "absent");
            expect((yield* marks.failed("p", 1_000)).length).toBe(1);

            // Many bindings in one call: SQL hosts split the statements.
            const many = Array.makeBy(150, (index) => `m${String(index).padStart(3, "0")}`);
            yield* Effect.orDie(marks.mark("many", many));
            yield* Effect.orDie(marks.mark("many", many));
            const all = yield* marks.read("many", many);
            expect(all.size).toBe(150);
            expect(Array.every([...all.values()], (row) => row.seq === 2)).toBe(true);
            expect(yield* marks.due("many", 0, 1_000)).toHaveLength(150);
          }),
      );
      recordsTest(
        "R7b projection mark summaries have disjoint fresh, due retry and backoff counts",
        ({ marks }) =>
          Effect.gen(function* () {
            expect(yield* marks.summary("summary", 3_000)).toEqual({
              fresh: 0,
              sleeping: 0,
              retryDue: 0,
              backingOff: 0,
              stopped: 0,
              nextDueAt: Option.none(),
            });
            yield* Effect.orDie(marks.mark("summary", ["fresh"]));
            yield* marks.fail("summary", "past", {
              attempts: 1,
              dueAt: Option.some(2_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            yield* marks.fail("summary", "now", {
              attempts: 2,
              dueAt: Option.some(3_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            yield* marks.fail("summary", "future", {
              attempts: 3,
              dueAt: Option.some(4_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            yield* marks.fail("other", "future", {
              attempts: 1,
              dueAt: Option.some(5_000),
              failure: { at: 1, reason: Option.none(), message: "failed" },
            });
            expect(yield* marks.summary("summary", 3_000)).toEqual({
              fresh: 1,
              sleeping: 0,
              retryDue: 2,
              backingOff: 1,
              stopped: 0,
              nextDueAt: Option.some(0),
            });
            yield* marks.remove("summary", "fresh");
            expect(yield* marks.summary("summary", 1_000)).toEqual({
              fresh: 0,
              sleeping: 0,
              retryDue: 0,
              backingOff: 3,
              stopped: 0,
              nextDueAt: Option.some(2_000),
            });
            expect(yield* marks.summary("summary", 4_000)).toEqual({
              fresh: 0,
              sleeping: 0,
              retryDue: 3,
              backingOff: 0,
              stopped: 0,
              nextDueAt: Option.some(2_000),
            });
          }),
      );
      recordsTest(
        "R9 a replaced prefix rolls back with the transaction, and a rejected one writes nothing",
        ({ boundary }) =>
          Effect.gen(function* () {
            yield* fill(["a", "b", "c"]);
            const before = yield* stored();

            const failed = yield* Effect.exit(
              boundary.withTransaction(
                Effect.gen(function* () {
                  applied(
                    yield* mutate(replace(at(2), [write("x"), copy(at(2))])),
                    "PrefixReplaced",
                  );
                  expect(yield* stored()).not.toEqual(before);

                  return yield* Effect.fail("rollback");
                }),
              ),
            );

            expect(Exit.isFailure(failed)).toBe(true);
            expect(yield* stored()).toEqual(before);

            // The caller catches the rejection, so its transaction commits.
            const missing = replace(at(3), [write("x"), copy(at(1)), copy(headOffset(at(9), 1))]);
            rejected(
              yield* boundary.withTransaction(mutate(missing).pipe(Effect.flip, Effect.orDie)),
              "changed",
            );
            expect(yield* stored()).toEqual(before);
          }),
      );
      recordsTest("R7d stops, failures, resume, listings and moved seq resets", ({ marks }) =>
        projectionMarksContract(marks),
      );
      recordsTest(
        "R7e failure, resume and clear roll back with the boundary",
        ({ boundary, marks }) => projectionMarksTransactionContract(marks, boundary),
      );
      recordsTest(
        "R8 marks written by a commit hook commit and roll back with the write",
        ({ boundary, hooks, marks }) =>
          Effect.gen(function* () {
            yield* hooks.beforeCommit((ids) => marks.mark("p", [...ids]));

            yield* mutate(create());
            expect((yield* marks.read("p", [id])).get(id)?.seq).toBe(1);

            const failed = yield* Effect.exit(
              boundary.withTransaction(Effect.andThen(mutate(append()), Effect.fail("rollback"))),
            );

            expect(Exit.isFailure(failed)).toBe(true);
            expect((yield* marks.read("p", [id])).get(id)?.seq).toBe(1);
            yield* mutate(append());
            expect((yield* marks.read("p", [id])).get(id)?.seq).toBe(2);
          }),
      );
      test(
        "01 Append advances tail and folds close atomically",
        Effect.gen(function* () {
          yield* mutate(create());
          applied(
            yield* mutate(
              append({ patch: { currentOffset: one, lifecycle: { closed: true, closedAt: 7 } } }),
            ),
            "Appended",
          );
          expect(yield* current).toMatchObject({
            currentOffset: one,
            lifecycle: { closed: true, closedAt: 7 },
          });
          const storage = yield* Storage;
          expect((yield* storage.messages(id, {})).length).toBe(1);
        }),
      );

      for (const [number, reason] of [
        ["02", "offset"],
        ["03", "closed"],
        ["04", "producer"],
        ["05", "absent producer"],
      ] as const) {
        test(
          `${number} rejects ${reason} precondition without writes`,
          Effect.gen(function* () {
            yield* mutate(create());
            yield* mutate(
              append({
                producer: { producerId, expected: Option.none(), next: { epoch: 1, lastSeq: 0 } },
              }),
            );
            const before = yield* current;

            const out = yield* Effect.flip(
              mutate(
                append({
                  messages: [{ offset: two, data: encode("b"), timestamp: 1 }],
                  patch: { currentOffset: two, lifecycle: { closed: true } },
                  expectedOffset: reason === "offset" ? ZERO_OFFSET : one,
                  expectedClosed: reason === "closed",
                  producer: {
                    producerId,
                    expected:
                      reason === "absent producer"
                        ? Option.none()
                        : Option.some({ epoch: 9, lastSeq: 9 }),
                    next: { epoch: 2, lastSeq: 0 },
                  },
                }),
              ),
            );

            rejected(out, reason === "absent producer" ? "producer" : reason);
            expect(yield* current).toEqual(before);
            const storage = yield* Storage;
            expect((yield* storage.messages(id, {})).length).toBe(1);
            expect(yield* storage.producer(id, producerId)).toEqual(
              Option.some({ epoch: 1, lastSeq: 0 }),
            );

            if (Predicate.isTagged(out, "MutationRejected"))
              expect(out.record).toEqual(Option.some(before));
          }),
        );
      }

      test(
        "06 lifecycle-only TTL touch preserves tail",
        Effect.gen(function* () {
          yield* mutate(create());
          applied(
            yield* mutate(append({ messages: [], patch: { lifecycle: { expiresAtMs: 100 } } })),
            "Appended",
          );
          expect(yield* current).toMatchObject({
            currentOffset: ZERO_OFFSET,
            lifecycle: { expiresAtMs: 100 },
          });
        }),
      );
      test(
        "07 exclusive after, inclusive until, lexical order and limit",
        Effect.gen(function* () {
          yield* mutate(create());

          const three = next(two),
            four = next(three);

          yield* mutate(
            append({
              messages: Array.map([four, one, three, two], (offset) => ({
                offset,
                data: encode(offset),
                timestamp: 0,
              })),
              patch: { currentOffset: four },
            }),
          );
          const storage = yield* Storage;
          expect(Array.map(yield* storage.messages(id, {}), (m) => m.offset)).toEqual([
            one,
            two,
            three,
            four,
          ]);
          expect(
            Array.map(yield* storage.messages(id, { after: one, until: three }), (m) => m.offset),
          ).toEqual([two, three]);
          expect(
            Array.map(
              yield* storage.messages(id, { after: one, until: four, limit: 1 }),
              (m) => m.offset,
            ),
          ).toEqual([two]);
          expect(yield* storage.messages(id, { limit: 0 })).toEqual([]);
        }),
      );
      test(
        "08 first changes element differs from stale observed offset",
        Effect.gen(function* () {
          yield* mutate(create());
          yield* mutate(append());
          const { initial } = yield* observe;
          expect(initial.currentOffset).toBe(one);
        }),
      );
      test(
        "09 timeout returns no changed value and consumer re-reads fresh snapshot",
        Effect.gen(function* () {
          yield* mutate(create());
          const { queue, initial } = yield* observe;

          const pending = yield* Stream.fromQueue(queue).pipe(
            Stream.filter(
              (s) =>
                s.currentOffset !== initial.currentOffset ||
                s.closed !== initial.closed ||
                s.present !== initial.present,
            ),
            Stream.take(1),
            Stream.runCollect,
            Effect.timeoutOption(100),
            Effect.forkScoped,
          );

          yield* TestClock.adjust(100);
          expect(yield* Fiber.join(pending)).toEqual(Option.none());
          const storage = yield* Storage;
          expect(Option.getOrThrow(yield* storage.record(id)).currentOffset).toBe(
            initial.currentOffset,
          );
        }),
      );

      for (const [number, action] of [
        ["10", "append"],
        ["11", "close"],
        ["12", "soft delete"],
        ["13", "purge"],
      ] as const) {
        test(
          `${number} parked changes subscriber wakes on ${action}`,
          Effect.gen(function* () {
            yield* mutate(create());

            if (action === "soft delete") yield* fork();
            const { queue } = yield* observe;
            yield* mutate(
              Match.value(action).pipe(
                Match.when("append", () => append()),
                Match.when("close", () =>
                  append({ messages: [], patch: { lifecycle: { closed: true } } }),
                ),
                Match.orElse(() => remove()),
              ),
            );
            yield* tick;
            const value = yield* Queue.take(queue);

            if (action === "append") expect(value.currentOffset).toBe(one);

            if (action === "close") expect(value.closed).toBe(true);

            if (action === "soft delete") expect(value.softDeleted).toBe(true);

            if (action === "purge") expect(value.present).toBe(false);
          }),
          action !== "soft delete" || options.expected.fork === "chain",
          "soft deletion requires chain fork",
        );
      }

      test(
        "14 purge then re-create lower offset is a change",
        Effect.gen(function* () {
          yield* mutate(create());
          yield* mutate(append());
          const { queue } = yield* observe;
          yield* mutate(remove());
          yield* mutate(create());
          yield* tick;
          const storage = yield* Storage;
          const values = yield* storage.changes(id).pipe(Stream.take(1), Stream.runCollect);
          expect(values[0]).toMatchObject({ present: true, currentOffset: ZERO_OFFSET });
          expect((yield* Queue.take(queue)).currentOffset).not.toBe(one);
        }),
      );
      test(
        "15 commit before subscription survives lost-notify race",
        Effect.gen(function* () {
          yield* mutate(create());
          yield* mutate(append());
          const { initial } = yield* observe;
          expect(initial).toEqual({
            present: true,
            currentOffset: one,
            closed: false,
            softDeleted: false,
          });
        }),
      );
      test(
        "16 consumer ignores a non-advancing wake then observes advance",
        Effect.gen(function* () {
          yield* mutate(create());
          const { queue } = yield* observe;
          const unchanged = yield* Deferred.make<void>();

          const result = yield* Stream.fromQueue(queue).pipe(
            Stream.tap((s) =>
              s.currentOffset === ZERO_OFFSET
                ? Deferred.succeed(unchanged, undefined)
                : Effect.void,
            ),
            Stream.filter((s) => s.currentOffset !== ZERO_OFFSET),
            Stream.take(1),
            Stream.runCollect,
            Effect.forkScoped,
          );

          yield* mutate(append({ messages: [], patch: { lifecycle: { expiresAtMs: 100 } } }));
          yield* tick;
          yield* Deferred.await(unchanged);
          expect(result.pollUnsafe()).toBeUndefined();
          yield* mutate(append());
          yield* tick;
          expect((yield* Fiber.join(result))[0]?.currentOffset).toBe(one);
        }),
      );
      test(
        "17 repeated Create rejects exists with original record",
        Effect.gen(function* () {
          yield* mutate(create());
          const out = yield* Effect.flip(mutate(create()));
          rejected(out, "exists");

          if (Predicate.isTagged(out, "MutationRejected"))
            expect(out.record).toEqual(Option.some(record()));
        }),
      );
      test(
        "18 Create persists an already-closed record",
        Effect.gen(function* () {
          yield* mutate(
            create({ ...record(), lifecycle: { closed: true, closedAt: 9, softDeleted: false } }),
          );
          expect((yield* current).lifecycle.closedAt).toBe(9);
        }),
      );
      test(
        "19 fork capability is an explicit value",
        Effect.gen(function* () {
          const storage = yield* Storage;
          expect(["none", "copy", "chain"]).toContain(storage.capabilities.fork);
          expect(storage.capabilities.fork).toBe(options.expected.fork);
        }),
      );
      test(
        "20 fork Create is idempotent and missing source rejects",
        Effect.gen(function* () {
          yield* mutate(create());
          yield* mutate(append());
          applied(yield* fork(), "Created");
          const exists = yield* Effect.flip(fork());
          rejected(exists, "exists");

          if (Predicate.isTagged(exists, "MutationRejected"))
            expect(exists.record).toEqual(yield* (yield* Storage).record(child));
          rejected(
            yield* Effect.flip(
              mutate({
                _tag: "Create",
                record: record(StreamId.make("other")),
                initialMessages: [],
                forkSource: { id: StreamId.make("missing"), liveAtOffset: ZERO_OFFSET },
              }),
            ),
            "fork-source-gone",
          );
        }),
        options.expected.fork !== "none",
        "fork unavailable",
      );
      test(
        "21 delete purges record, messages and producers",
        Effect.gen(function* () {
          yield* mutate(create());
          yield* mutate(
            append({
              producer: { producerId, expected: Option.none(), next: { epoch: 0, lastSeq: 0 } },
            }),
          );
          applied(yield* mutate(remove()), "Purged");
          const storage = yield* Storage;
          expect(yield* storage.record(id)).toEqual(Option.none());
          expect(yield* storage.messages(id, {})).toEqual([]);
          expect(yield* storage.producer(id, producerId)).toEqual(Option.none());
        }),
      );
      test(
        "22 delete missing or soft-deleted rejects not-found or gone",
        Effect.gen(function* () {
          rejected(yield* Effect.flip(mutate(remove())), "not-found");
          yield* mutate(create({ ...record(), lifecycle: { closed: false, softDeleted: true } }));
          rejected(yield* Effect.flip(mutate(remove())), "gone");
          rejected(
            yield* Effect.flip(
              mutate({
                _tag: "Delete",
                streamId: id,
                reason: "expiry",
                expectedExpiresAtMs: 3,
              }),
            ),
            "gone",
          );
        }),
      );
      test(
        "23 stale expiry deletion leaves renewed deadline intact",
        Effect.gen(function* () {
          yield* mutate(
            create({
              ...record(),
              lifecycle: { closed: false, softDeleted: false, expiresAtMs: 100 },
            }),
          );
          rejected(
            yield* Effect.flip(
              mutate({
                _tag: "Delete",
                streamId: id,
                reason: "expiry",
                expectedExpiresAtMs: 99,
              }),
            ),
            "expiry-mismatch",
          );
          expect((yield* current).lifecycle.expiresAtMs).toBe(100);
          applied(
            yield* mutate({
              _tag: "Delete",
              streamId: id,
              reason: "expiry",
              expectedExpiresAtMs: 100,
            }),
            "Purged",
          );
        }),
      );
      test(
        `24 ${options.expected.fork === "chain" ? "soft-delete ancestor then cascade purge" : "purging copied source leaves child readable"}`,
        Effect.gen(function* () {
          yield* mutate(create());
          yield* mutate(append());
          yield* fork();
          applied(
            yield* mutate(remove()),
            options.expected.fork === "chain" ? "SoftDeleted" : "Purged",
          );
          const storage = yield* Storage;
          expect(
            Array.map(yield* storage.messages(child, {}), (m) => new TextDecoder().decode(m.data)),
          ).toEqual(["a"]);

          if (options.expected.fork === "chain")
            rejected(yield* Effect.flip(mutate(remove())), "gone");
          yield* mutate(remove(child));
          expect(yield* storage.record(id)).toEqual(Option.none());
          expect(yield* storage.record(child)).toEqual(Option.none());
        }),
        options.expected.fork !== "none",
        "fork unavailable",
      );
      test(
        "25 interruption ends parked subscriber without fault and runs finalizer",
        Effect.gen(function* () {
          yield* mutate(create());
          const storage = yield* Storage;
          const ready = yield* Deferred.make<void>();
          const done = yield* Deferred.make<void>();

          const fiber = yield* storage.changes(id).pipe(
            Stream.tap(() => Deferred.succeed(ready, undefined)),
            Stream.runDrain,
            Effect.ensuring(Deferred.succeed(done, undefined)),
            Effect.forkScoped,
          );

          yield* Deferred.await(ready);
          yield* Fiber.interrupt(fiber);
          yield* Deferred.await(done);
          const exit = yield* Fiber.await(fiber);
          expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
          yield* mutate(append());
          expect((yield* observe).initial.currentOffset).toBe(one);
        }),
      );
      test(
        "26 store mutation is all or nothing with first failure index",
        Effect.gen(function* () {
          yield* mutate(create());
          const storage = yield* Storage;

          const out = yield* Effect.flip(
            storage.mutate({
              operations: [create(record(child)), append({ expectedOffset: one })],
            }),
          );

          rejected(out, "offset");

          if (Predicate.isTagged(out, "MutationRejected")) expect(out.index).toBe(1);
          expect(yield* storage.record(child)).toEqual(Option.none());
          expect((yield* current).currentOffset).toBe(ZERO_OFFSET);
          const success = yield* storage.mutate({ operations: [create(record(child)), append()] });
          expect(success).toMatchObject({ _tag: "Applied" });
          expect(Option.isSome(yield* storage.record(child))).toBe(true);
        }),
        options.expected.atomicScope === "store",
        "requires store atomic scope",
      );
      test(
        "27 stream mutation rejects multiple targets as a defect",
        Effect.gen(function* () {
          const storage = yield* Storage;

          const exit = yield* Effect.exit(
            storage.mutate({ operations: [create(), create(record(child))] }),
          );

          expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
          expect(yield* storage.record(id)).toEqual(Option.none());
        }),
        options.expected.atomicScope === "stream",
        "requires stream atomic scope",
      );
      test(
        "28 polling observes mutation within one virtual tick",
        Effect.gen(function* () {
          yield* mutate(create());
          const { queue } = yield* observe;
          yield* mutate(append());
          yield* tick;
          expect((yield* Queue.take(queue)).currentOffset).toBe(one);
        }),
        options.expected.wake === "poll",
        "requires polling wake",
      );
      test(
        "29 lazy index is None; indexed returns and updates earliest deadline",
        Effect.gen(function* () {
          const storage = yield* Storage;
          yield* mutate(
            create({
              ...record(),
              lifecycle: { closed: false, softDeleted: false, expiresAtMs: 200 },
            }),
          );
          yield* mutate(
            create({
              ...record(child),
              lifecycle: { closed: false, softDeleted: false, expiresAtMs: 100 },
            }),
          );
          expect(yield* storage.nextExpiry).toEqual(
            options.expected.expiryIndex === "indexed"
              ? Option.some({ at: 100, streamId: child })
              : Option.none(),
          );
          yield* mutate(remove(child));
          expect(yield* storage.nextExpiry).toEqual(
            options.expected.expiryIndex === "indexed"
              ? Option.some({ at: 200, streamId: id })
              : Option.none(),
          );
          yield* mutate(append({ messages: [], patch: { clear: ["expiresAtMs"] } }));
          expect(yield* storage.nextExpiry).toEqual(Option.none());
        }),
      );
      test(
        "30 records and byte arrays do not alias input or returned values",
        Effect.gen(function* () {
          const input = { ...record(), config: { contentType: "text/plain", createdAt: 0 } };
          const bytes = encode("a");
          const storage = yield* Storage;

          const outcome = yield* mutate({
            _tag: "Create",
            record: input,
            initialMessages: [{ offset: one, data: bytes, timestamp: 0 }],
          });

          const created = Option.getOrThrow(
            Option.fromUndefinedOr(
              Predicate.isTagged(outcome, "Applied") ? outcome.results[0]?.record : undefined,
            ),
          );

          expect(created).not.toBe(input);
          expect(created.config).not.toBe(input.config);
          expect(created.lifecycle).not.toBe(input.lifecycle);
          input.config.contentType = "changed";

          // SAFETY: this test deliberately mutates readonly API output to prove it cannot alias storage.
          const mutableCreated = created as {
            config: { contentType: string };
            lifecycle: { closed: boolean };
          };

          mutableCreated.config.contentType = "result-changed";
          mutableCreated.lifecycle.closed = true;
          bytes[0] = 98;
          const messages = yield* storage.messages(id, {});
          messages[0]?.data.fill(99);
          expect((yield* current).config.contentType).toBe("text/plain");
          expect((yield* current).lifecycle.closed).toBe(false);
          expect(new TextDecoder().decode((yield* storage.messages(id, {}))[0]?.data)).toBe("a");

          const first = yield* current,
            second = yield* current;

          expect(first).not.toBe(second);
          expect(first.config).not.toBe(second.config);
          expect(first.lifecycle).not.toBe(second.lifecycle);
        }),
      );
      test(
        "31 duplicate stream targets are a defect in every mode",
        Effect.gen(function* () {
          const storage = yield* Storage;
          const exit = yield* Effect.exit(storage.mutate({ operations: [create(), create()] }));
          expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
          expect(yield* storage.record(id)).toEqual(Option.none());
        }),
      );
      test(
        "32 patch clears optional fields and preserves unrelated values",
        Effect.gen(function* () {
          yield* mutate(
            create({
              ...record(),
              config: { contentType: "text/plain", createdAt: 0, ttlSeconds: 1, expiresAt: "date" },
              lifecycle: { closed: false, softDeleted: false, lastSeq: "x", expiresAtMs: 100 },
            }),
          );
          yield* mutate(
            append({
              messages: [],
              patch: { clear: ["ttlSeconds", "expiresAt", "lastSeq", "expiresAtMs"] },
            }),
          );
          expect(yield* current).toEqual(record());
        }),
      );
      test(
        "33 nested fork boundaries and siblings survive until the last dependent is purged",
        Effect.gen(function* () {
          const storage = yield* Storage;
          const grandchild = StreamId.make("grandchild");
          const sibling = StreamId.make("sibling");
          yield* mutate(create());
          yield* mutate(append());
          yield* mutate(
            append({
              messages: [{ offset: two, data: encode("excluded"), timestamp: 1 }],
              patch: { currentOffset: two },
            }),
          );
          applied(yield* fork(id, child, one), "Created");
          yield* mutate(
            append({
              streamId: child,
              messages: [{ offset: two, data: encode("child"), timestamp: 2 }],
              patch: { currentOffset: two },
            }),
          );
          applied(yield* fork(child, grandchild), "Created");
          applied(yield* fork(id, sibling, one), "Created");

          const texts = (streamId: StreamId) =>
            storage
              .messages(streamId, {})
              .pipe(
                Effect.map((messages) =>
                  Array.map(messages, (m) => new TextDecoder().decode(m.data)),
                ),
              );

          expect(yield* texts(grandchild)).toEqual(["a", "child"]);
          expect(yield* texts(sibling)).toEqual(["a"]);
          const deletion = options.expected.fork === "chain" ? "SoftDeleted" : "Purged";
          applied(yield* mutate(remove()), deletion);
          applied(yield* mutate(remove(child)), deletion);
          expect(yield* texts(grandchild)).toEqual(["a", "child"]);
          applied(yield* mutate(remove(grandchild)), "Purged");
          expect(yield* storage.record(child)).toEqual(Option.none());
          expect(Option.isSome(yield* storage.record(id))).toBe(options.expected.fork === "chain");
          expect(yield* texts(sibling)).toEqual(["a"]);
          applied(yield* mutate(remove(sibling)), "Purged");

          for (const streamId of [id, child, grandchild, sibling]) {
            expect(yield* storage.record(streamId)).toEqual(Option.none());
            expect(yield* storage.messages(streamId, {})).toEqual([]);
          }
        }),
        options.expected.fork !== "none",
        "fork unavailable",
      );
      test(
        "34 atomic fork and source deletion retain lineage in either operation order",
        Effect.gen(function* () {
          const storage = yield* Storage;

          for (const deleteFirst of [false, true]) {
            yield* mutate(create());
            yield* mutate(append());

            const creation: Operation = {
              _tag: "Create",
              initialMessages: [],
              record: {
                ...record(child),
                currentOffset: one,
                lifecycle: { closed: false, softDeleted: false, forkedFrom: id, forkOffset: one },
              },
              forkSource: { id, liveAtOffset: one },
            };

            const outcome = yield* storage.mutate({
              operations: deleteFirst ? [remove(), creation] : [creation, remove()],
            });

            expect(outcome).toMatchObject({ _tag: "Applied" });

            if (Predicate.isTagged(outcome, "Applied"))
              expect(Array.map(outcome.results, ({ _tag: tag }) => tag)).toEqual(
                deleteFirst ? ["SoftDeleted", "Created"] : ["Created", "SoftDeleted"],
              );
            expect((yield* current).lifecycle.softDeleted).toBe(true);
            expect(Array.map(yield* storage.messages(child, {}), (m) => m.offset)).toEqual([one]);
            yield* mutate(remove(child));
            expect(yield* storage.record(id)).toEqual(Option.none());
          }
        }),
        options.expected.fork === "chain" && options.expected.atomicScope === "store",
        "requires chain fork and store atomic scope",
      );
      test(
        "34a committed broadcasts without replay and releases each subscription independently",
        Effect.gen(function* () {
          const storage = yield* Storage;
          let released = 0;
          const scope = yield* Scope.fork(yield* Scope.Scope);

          const first = yield* storage.committed.pipe(
            Effect.tap(() =>
              Effect.addFinalizer(() =>
                Effect.sync(() => {
                  released += 1;
                }),
              ),
            ),
            Scope.provide(scope),
          );

          yield* mutate(create());
          expect(yield* PubSub.take(first)).toEqual([id]);
          const second = yield* storage.committed;
          expect(yield* PubSub.takeUpTo(second, Infinity)).toEqual([]);
          yield* mutate(append());
          expect(yield* PubSub.take(first)).toEqual([id]);
          expect(yield* PubSub.take(second)).toEqual([id]);
          yield* Scope.close(scope, Exit.void);
          expect(released).toBe(1);
          yield* mutate(remove());
          expect(yield* PubSub.take(second)).toEqual([id]);
        }),
      );
      test(
        "35 committed reports the ids of create, append, delete and expiry after commit",
        Effect.gen(function* () {
          const storage = yield* Storage;
          const expiring = StreamId.make("expiring");
          const committed = yield* storage.committed;

          yield* mutate(create());
          expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([[id]]);
          yield* mutate(append());
          rejected(yield* Effect.flip(mutate(create())), "exists");
          yield* mutate(remove());
          yield* mutate(
            create({
              ...record(expiring),
              lifecycle: { closed: false, softDeleted: false, expiresAtMs: 100 },
            }),
          );
          yield* mutate({
            _tag: "Delete",
            streamId: expiring,
            reason: "expiry",
            expectedExpiresAtMs: 100,
          });
          // The rejected create reports nothing.
          expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([
            [id],
            [id],
            [expiring],
            [expiring],
          ]);
        }),
      );
      test(
        "36 ReplacePrefix stores the head at free offsets and changes nothing else",
        Effect.gen(function* () {
          const storage = yield* Storage;
          yield* fill([...awkward, "through", "later"]);
          yield* mutate(
            append({
              messages: [],
              patch: { lifecycle: { closed: true, closedAt: 5, expiresAtMs: 900 } },
              producer: { producerId, expected: Option.none(), next: { epoch: 1, lastSeq: 2 } },
            }),
          );
          const before = yield* current;
          const through = at(awkward.length + 1);
          const committed = yield* storage.committed;
          const copies = Array.map(awkward, (_, index) => copy(at(index + 1)));

          const out = yield* mutate(
            replace(through, [
              write("start"),
              ...copies,
              write("middle"),
              copy(at(1)),
              write("end"),
            ]),
          );

          const after = { ...before, horizon: headOffset(through, 1) };
          expect(out.results).toEqual([
            { _tag: "PrefixReplaced", record: after, removed: awkward.length + 1 },
          ]);
          const texts = ["start", ...awkward, "middle", awkward[0], "end"];
          const time = (awkward.length + 1) * 10;
          expect(yield* stored()).toEqual([
            ...Array.map(texts, (text, index) => [
              index === texts.length - 1 ? through : headOffset(through, index + 1),
              time,
              text,
            ]),
            [next(through), time + 10, "later"],
          ]);
          expect(yield* current).toEqual(after);
          expect(yield* storage.producer(id, producerId)).toEqual(
            Option.some({ epoch: 1, lastSeq: 2 }),
          );
          // The tail did not move, so nobody has to wake.
          expect(yield* PubSub.takeUpTo(committed, Infinity)).toEqual([]);
        }),
      );
      test(
        "37 ReplacePrefix takes an empty head, a head of one, and a copy as the last message",
        Effect.gen(function* () {
          yield* fill(["a", "b", "c", "d", "e", "f"]);
          yield* mutate(replace(at(1), []));
          expect(Array.map(yield* stored(), ([, , text]) => text)).toEqual([
            "b",
            "c",
            "d",
            "e",
            "f",
          ]);
          yield* mutate(replace(at(3), [copy(at(2))], { expectedHorizon: headOffset(at(1), 1) }));
          expect((yield* stored())[0]).toEqual([at(3), 30, "b"]);
          yield* mutate(
            replace(at(5), [copy(at(3)), copy(at(5))], { expectedHorizon: headOffset(at(3), 1) }),
          );
          expect(yield* stored()).toEqual([
            [headOffset(at(5), 1), 50, "b"],
            [at(5), 50, "e"],
            [at(6), 60, "f"],
          ]);
          // A later replace can copy any message of an earlier head, its end included.
          const first = headOffset(at(5), 1);

          yield* mutate(
            replace(at(6), [copy(at(5)), copy(at(6)), copy(first)], { expectedHorizon: first }),
          );
          expect(yield* stored()).toEqual([
            [headOffset(at(6), 1), 60, "e"],
            [headOffset(at(6), 2), 60, "f"],
            [at(6), 60, "b"],
          ]);
          expect((yield* current).currentOffset).toBe(at(6));
        }),
      );
      test(
        "38 ReplacePrefix removes nothing below the first message or under an earlier head",
        Effect.gen(function* () {
          yield* fill(["a", "b", "c", "d"]);
          // A stream that was never trimmed has nothing at the zero offset, and keeps no horizon.
          const untrimmed = yield* current;
          expect((yield* mutate(replace(ZERO_OFFSET, []))).results).toEqual([
            { _tag: "PrefixReplaced", record: untrimmed, removed: 0 },
          ]);
          expect(yield* current).toEqual(untrimmed);
          yield* mutate(replace(at(3), [write("x"), write("y"), copy(at(3))]));
          const before = yield* stored();

          for (const through of [
            ZERO_OFFSET,
            at(1),
            at(2),
            headOffset(at(3), 1),
            headOffset(at(3), 2),
            at(3),
          ])
            expect((yield* mutate(replace(through, []))).results[0]).toMatchObject({
              _tag: "PrefixReplaced",
              removed: 0,
            });

          expect(yield* stored()).toEqual(before);
        }),
      );
      test(
        "39 ReplacePrefix rejects an unknown offset, a changed stream and a missing stream",
        Effect.gen(function* () {
          rejected(yield* Effect.flip(mutate(replace(at(1), []))), "not-found");
          yield* fill(["a", "b", "c"]);
          const before = yield* stored();
          rejected(yield* Effect.flip(mutate(replace(at(4), []))), "unknown-offset");
          rejected(yield* Effect.flip(mutate(replace(headOffset(at(3), 1), []))), "unknown-offset");
          rejected(yield* Effect.flip(mutate(replace(at(2), [], { createdAt: 1 }))), "changed");

          // The horizon is checked before `through`.
          for (const expectedHorizon of [ZERO_OFFSET, headOffset(at(1), 1)])
            for (const through of [at(2), at(4)])
              rejected(
                yield* Effect.flip(mutate(replace(through, [write("x")], { expectedHorizon }))),
                "changed",
              );

          rejected(
            yield* Effect.flip(
              mutate(replace(at(3), [copy(at(1)), copy(headOffset(at(2), 1)), write("end")])),
            ),
            "changed",
          );
          expect(yield* stored()).toEqual(before);

          // The end of a head took the offset of message 1. A plan from before that head would
          // copy the wrong message, although it finds one. The horizon gives it away.
          yield* mutate(replace(at(1), [write("x"), write("end")]));
          const replaced = yield* stored();
          rejected(
            yield* Effect.flip(mutate(replace(at(3), [copy(at(1)), copy(at(2))]))),
            "changed",
          );
          expect(yield* stored()).toEqual(replaced);

          // The same copies are right in a plan that saw the head.
          yield* mutate(
            replace(at(3), [copy(at(1)), copy(at(2))], { expectedHorizon: headOffset(at(1), 1) }),
          );
          expect(Array.map(yield* stored(), ([, , text]) => text)).toEqual(["end", "b"]);
        }),
      );
      test(
        "40 ReplacePrefix refuses a fork",
        Effect.gen(function* () {
          yield* fill(["a", "b"]);
          yield* fork();

          rejected(
            yield* Effect.flip(
              mutate({
                _tag: "ReplacePrefix",
                streamId: child,
                through: at(1),
                expectedCreatedAt: 0,
                head: [],
              }),
            ),
            "forked",
          );
        }),
        options.expected.fork !== "none",
        "fork unavailable",
      );
      test(
        "41 ReplacePrefix refuses a fork source, and a fork refuses a stream with a head",
        Effect.gen(function* () {
          yield* fill(["a", "b", "c"]);
          yield* fork(id, child, at(2));
          rejected(yield* Effect.flip(mutate(replace(at(1), []))), "forked");
          yield* mutate(remove(child));
          yield* mutate(replace(at(2), [copy(at(1)), copy(at(2))]));
          rejected(yield* Effect.flip(fork()), "forked");
          const storage = yield* Storage;
          expect(yield* storage.record(child)).toEqual(Option.none());
        }),
        options.expected.fork === "chain",
        "requires chain fork",
      );
      test(
        "42 ReplacePrefix keeps the order of more copies than one statement takes",
        Effect.gen(function* () {
          const count = 2_500;
          yield* fill(Array.makeBy(count, String));
          const offsets = Array.map(yield* stored(), ([offset]) => offset);
          const through = offsets[count - 1]!;
          const kept = Array.reverse(Array.take(offsets, 2_100));

          const out = yield* mutate(
            replace(through, [write("start"), ...Array.map(kept, copy), write("end")]),
          );

          expect(out.results[0]).toMatchObject({ removed: count });
          const result = yield* stored();
          expect(Array.map(result, ([, , text]) => text)).toEqual([
            "start",
            ...Array.reverse(Array.makeBy(2_100, String)),
            "end",
          ]);
          expect(result.at(-1)?.[0]).toBe(through);
        }),
      );
      test(
        "43 ReplacePrefix sets the horizon to the first offset of the head, and an append keeps it",
        Effect.gen(function* () {
          yield* fill(["a", "b", "c", "d"]);
          const before = yield* current;
          expect("horizon" in before).toBe(false);
          // A head of none, of two and of one, each with the same rule.
          const trimmed = { ...before, horizon: headOffset(at(1), 1) };

          const out = yield* mutate(replace(at(1), []));
          expect(out.results).toEqual([{ _tag: "PrefixReplaced", record: trimmed, removed: 1 }]);
          expect(yield* current).toEqual(trimmed);

          yield* mutate(append({ messages: [], patch: { lifecycle: { expiresAtMs: 900 } } }));
          expect((yield* current).horizon).toBe(headOffset(at(1), 1));

          yield* mutate(
            replace(at(3), [write("x"), write("y")], { expectedHorizon: headOffset(at(1), 1) }),
          );
          expect((yield* current).horizon).toBe(headOffset(at(3), 1));

          yield* mutate(replace(at(4), [write("z")], { expectedHorizon: headOffset(at(3), 1) }));
          expect((yield* current).horizon).toBe(headOffset(at(4), 1));
        }),
      );
      test(
        "44 ReplacePrefix at or below the last one changes nothing, after a head of one or none",
        Effect.gen(function* () {
          yield* fill(["a", "b", "c", "d"]);
          yield* mutate(replace(at(2), [write("sum")]));

          const unchanged = (through: StreamsyOffset) =>
            Effect.gen(function* () {
              const unmoved = yield* current;
              const messages = yield* stored();
              // The plan need not be right when there is nothing to remove.

              const out = yield* mutate(
                replace(through, [write("again")], { expectedHorizon: at(9) }),
              );

              expect(out.results).toEqual([
                { _tag: "PrefixReplaced", record: unmoved, removed: 0 },
              ]);
              expect(yield* stored()).toEqual(messages);
            });

          for (const n of [0, 1, 2]) yield* unchanged(at(n));
          yield* mutate(replace(at(4), [], { expectedHorizon: headOffset(at(2), 1) }));
          expect(yield* stored()).toEqual([]);

          for (const n of [2, 3, 4]) yield* unchanged(at(n));
        }),
      );
      test(
        "45 every ReplacePrefix that removes messages moves the horizon strictly forward",
        Effect.gen(function* () {
          const count = 12;
          yield* fill(Array.makeBy(count, String));
          let horizon: StreamsyOffset | undefined;

          // Heads of none, one, two and three messages, at neighbouring and distant offsets.
          for (const [n, size] of [
            [1, 1],
            [2, 0],
            [3, 2],
            [4, 1],
            [6, 3],
            [7, 0],
            [10, 2],
            [12, 1],
          ] as const) {
            const head = Array.makeBy(size, (k) => write(`${n}.${k}`));

            const out = yield* mutate(
              replace(at(n), head, horizon ? { expectedHorizon: horizon } : {}),
            );

            expect(out.results[0]).toMatchObject({ _tag: "PrefixReplaced" });
            const moved = (yield* current).horizon;
            expect(moved).toBe(headOffset(at(n), 1));

            if (horizon !== undefined) expect(moved! > horizon).toBe(true);

            // A plan from before this replace no longer applies.
            if (n < count)
              rejected(
                yield* Effect.flip(
                  mutate(replace(at(n + 1), [], horizon ? { expectedHorizon: horizon } : {})),
                ),
                "changed",
              );
            horizon = moved;
          }
        }),
      );

      for (const head of [[], [write("sum")]])
        test(
          `46 a fork refuses a stream that was trimmed to a head of ${head.length}`,
          Effect.gen(function* () {
            yield* fill(["a", "b", "c"]);
            yield* mutate(replace(at(2), head));

            for (const boundary of [ZERO_OFFSET, at(2), at(3)])
              rejected(yield* Effect.flip(fork(id, child, boundary)), "forked");
            const storage = yield* Storage;
            expect(yield* storage.record(child)).toEqual(Option.none());
          }),
          options.expected.fork === "chain",
          "requires chain fork",
        );
    });
  },
  /** The configured memory suite must exercise each shipped capability value. */
  assertModes(configurations: ReadonlyArray<StorageCapabilities>): void {
    it("configured contract runs cover both shipped capability modes", () => {
      for (const [key, expected] of Record.toEntries({
        fork: ["chain", "copy"],
        atomicScope: ["store", "stream"],
        wake: ["push", "poll"],
        expiryIndex: ["indexed", "lazy"],
      })) {
        expect(
          new Set(
            Array.map(
              configurations,
              (c) =>
                Option.getOrUndefined(
                  Array.findFirst(Record.toEntries(c), ([k]) => k === key),
                )?.[1],
            ),
          ),
        ).toEqual(new Set(expected));
      }
    });
  },
};
