/* oxlint-disable effecttsgo/strict-effect-provide -- Tests own their host Layers, including the deliberate foreign-owner case. */
import { expect, test } from "vitest";
import { SqlError } from "effect/sql";
import {
  Array,
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Result,
  Schema,
  Stream,
} from "effect";
import { MemoryStorage } from "../../../src/index.ts";
import * as Streams from "../../../src/toolkit/streams.ts";
import * as StreamAddress from "../../../src/toolkit/address.ts";
import { StreamId } from "../../../src/schema/index.ts";
import { StorageOwner } from "../../../src/storage/owner.ts";
import { memoryEnlist, ownerParts } from "../../../src/internal/index.ts";
import { layer as memoryOwner } from "../../../src/storage/memory/layer.ts";
import { makeBoundary, type TransactionParticipant } from "../../../src/storage/memory/boundary.ts";

const currentOwner = Effect.service(StorageOwner);

const currentRecords = Effect.map(currentOwner, (owner) => ownerParts(owner).records);

const currentStorage = Effect.map(currentOwner, (owner) => ownerParts(owner).storage);

/** Join the memory owner's open transaction on this fiber. */
const enlist = (owner: typeof StorageOwner.Service, participant: TransactionParticipant) =>
  memoryEnlist(ownerParts(owner).backend)(participant);

const sink = StreamAddress.json("fused-sink", { schema: Schema.String });

const turns = Effect.forEach([1, 2, 3, 4, 5], () => Effect.yieldNow, { discard: true });

for (const outcome of ["commit", "failure", "defect", "interrupt", "mutation-rejection"]) {
  test(`memory fused boundary: ${outcome}`, () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const boundary = yield* currentOwner;
        const records = yield* currentRecords;
        const storage = yield* currentStorage;
        expect((yield* Streams.create(sink))._tag).toBe("Created");
        yield* records.write("state", "0");
        yield* records.write("checkpoint", "0");

        const read = Effect.gen(function* () {
          const batches = yield* Streams.read(sink).pipe(Stream.runCollect);

          return {
            output: Array.flatMap(batches, (batch) => batch.items),
            state: Option.getOrThrow(yield* records.read("state")),
            checkpoint: Option.getOrThrow(yield* records.read("checkpoint")),
          };
        });

        const before = { output: [], state: "0", checkpoint: "0" };
        const after = { output: ["one"], state: "1", checkpoint: "1" };
        const pull = yield* Stream.toPull(storage.changes(sink.id));
        yield* pull;
        const wake = yield* pull.pipe(Effect.forkScoped);
        const written = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const calls: string[] = [];

        const first = {
          onCommit: () => {
            calls.push("commit first");
          },
          onRollback: () => {
            calls.push("rollback first");
          },
        };

        const second = {
          onCommit: () => {
            calls.push("commit second");
          },
          onRollback: () => {
            calls.push("rollback second");
          },
        };

        const owner = boundary;

        const transaction = yield* boundary
          .withTransaction(
            Effect.gen(function* () {
              yield* enlist(owner, first);
              yield* boundary.withTransaction(
                Effect.gen(function* () {
                  yield* enlist(owner, second);
                  yield* enlist(owner, first);
                  expect((yield* Streams.append(sink, ["one"]))._tag).toBe("Appended");
                  yield* records.write("state", "1");
                  yield* records.write("checkpoint", "1");
                }),
              );
              expect(yield* read).toEqual(after);
              yield* Deferred.succeed(written, undefined);
              yield* Deferred.await(release);

              if (outcome === "mutation-rejection")
                return yield* storage.mutate({
                  operations: [
                    { _tag: "Delete", streamId: StreamId.make("missing"), reason: "delete" },
                  ],
                });

              if (outcome === "failure") return yield* Effect.fail("after-sink");

              if (outcome === "defect") return yield* Effect.die("after-sink");

              return undefined;
            }),
          )
          .pipe(Effect.forkScoped);

        yield* Deferred.await(written);
        expect(calls).toEqual([]);
        expect(yield* read).toEqual(before);
        yield* turns;
        expect(wake.pollUnsafe()).toBeUndefined();

        if (outcome === "interrupt") yield* Fiber.interrupt(transaction);
        else yield* Deferred.succeed(release, undefined);
        const exit = yield* Fiber.await(transaction);
        expect(Exit.isSuccess(exit)).toBe(outcome === "commit");
        expect(calls).toEqual(
          outcome === "commit"
            ? ["commit first", "commit second"]
            : ["rollback second", "rollback first"],
        );

        if (outcome === "interrupt")
          expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);

        if (outcome === "defect")
          expect(Exit.isFailure(exit) && Result.getOrThrow(Cause.findDefect(exit.cause))).toBe(
            "after-sink",
          );

        if (outcome === "failure")
          expect(Exit.isFailure(exit) && Result.getOrThrow(Cause.findError(exit.cause))).toBe(
            "after-sink",
          );

        if (outcome === "mutation-rejection") {
          expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(false);
          expect(
            Exit.isFailure(exit) && Option.getOrThrow(Cause.findErrorOption(exit.cause)),
          ).toMatchObject({ _tag: "MutationRejected", reason: "not-found" });
        }

        expect(yield* read).toEqual(outcome === "commit" ? after : before);

        if (outcome === "commit") {
          const snapshots = yield* Fiber.join(wake);
          expect(snapshots[0]?.currentOffset).not.toBe("0000000000000000_0000000000000000");
        } else {
          yield* turns;
          expect(wake.pollUnsafe()).toBeUndefined();
          // A later successful transaction proves rollback released ownership and the permit.
          yield* boundary.withTransaction(Streams.append(sink, ["later"]));
          yield* Fiber.join(wake);
        }
      }).pipe(
        Effect.provide(MemoryStorage.layerProtocol()),
        Effect.scoped,
        Effect.timeout("5 seconds"),
      ),
    ));
}

test("enlist requires the matching draft on the owner fiber", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const boundary = yield* currentOwner;

      const participant = {
        onCommit: () => {
          throw new Error("unexpected commit");
        },
        onRollback: () => {
          throw new Error("unexpected rollback");
        },
      };

      const registration = enlist(boundary, participant);
      const noDraft = yield* registration.pipe(Effect.exit);
      expect(Exit.isFailure(noDraft) && Cause.findErrorOption(noDraft.cause)).toMatchObject({
        _tag: "Some",
        value: {
          _tag: "MemoryEnlistFault",
          message: "Enlisting requires the active memory owner fiber",
        },
      });

      yield* boundary.withTransaction(
        Effect.gen(function* () {
          const wrongOwner = yield* enlist(
            yield* Layer.build(memoryOwner()).pipe(
              Effect.map((context) => Context.get(context, StorageOwner)),
            ),
            participant,
          ).pipe(Effect.exit);

          expect(
            Exit.isFailure(wrongOwner) && Cause.findErrorOption(wrongOwner.cause),
          ).toMatchObject({
            _tag: "Some",
            value: {
              _tag: "MemoryEnlistFault",
              message: "Enlisting requires the active memory owner fiber",
            },
          });

          const child = yield* registration.pipe(Effect.forkScoped);
          const wrongFiber = yield* Fiber.await(child);
          expect(
            Exit.isFailure(wrongFiber) && Cause.findErrorOption(wrongFiber.cause),
          ).toMatchObject({
            _tag: "Some",
            value: {
              _tag: "MemoryEnlistFault",
              message: "Enlisting requires the active memory owner fiber",
            },
          });
        }),
      );
    }).pipe(Effect.provide(MemoryStorage.layerProtocol()), Effect.scoped),
  ));

for (const outcome of ["commit", "rollback"]) {
  test(`throwing participant preserves the ${outcome} and runs later callbacks`, () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const boundary = yield* currentOwner;
        const records = yield* currentRecords;
        const storage = yield* currentStorage;
        yield* Streams.create(sink);
        const pull = yield* Stream.toPull(storage.changes(sink.id));
        const before = yield* pull;
        const wake = yield* pull.pipe(Effect.forkScoped);
        const calls: string[] = [];
        const defect = new Error("participant threw");

        const other = {
          onCommit: () => {
            calls.push("commit");
          },
          onRollback: () => {
            calls.push("rollback");
          },
        };

        const broken = {
          onCommit: () => {
            throw defect;
          },
          onRollback: () => {
            throw defect;
          },
        };

        const owner = boundary;

        const exit = yield* boundary
          .withTransaction(
            Effect.gen(function* () {
              yield* enlist(owner, outcome === "commit" ? broken : other);
              yield* enlist(owner, outcome === "commit" ? other : broken);
              yield* records.write("state", "new");
              yield* Streams.append(sink, ["one"]);

              if (outcome === "rollback") return yield* Effect.fail("body failed");

              return yield* Effect.void;
            }),
          )
          .pipe(Effect.exit);

        expect(calls).toEqual([outcome]);

        const defects = Exit.isFailure(exit)
          ? Array.filter(exit.cause.reasons, Cause.isDieReason)
          : [];

        if (outcome === "commit") {
          expect(defects).toMatchObject([{ defect: { errors: [defect] } }]);
          expect(yield* records.read("state")).toEqual(Option.some("new"));
          expect(yield* Fiber.join(wake)).not.toEqual(before);
        } else {
          expect(defects).toMatchObject([{ defect: { errors: [defect] } }]);
          expect(Exit.isFailure(exit) && Cause.findErrorOption(exit.cause)).toEqual(
            Option.some("body failed"),
          );
          expect(yield* records.read("state")).toEqual(Option.none());
          yield* turns;
          expect(wake.pollUnsafe()).toBeUndefined();
        }

        const batches = yield* Streams.read(sink).pipe(Stream.runCollect);
        expect(Array.flatMap(batches, (batch) => batch.items)).toEqual(
          outcome === "commit" ? ["one"] : [],
        );
      }).pipe(
        Effect.provide(MemoryStorage.layerProtocol()),
        Effect.scoped,
        Effect.timeout("5 seconds"),
      ),
    ));
}

test("typed recovery cannot recover a throwing rollback participant", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const boundary = yield* currentOwner;
      const defect = new Error("participant threw");

      const participant = {
        onCommit: () => {},
        onRollback: () => {
          throw defect;
        },
      };

      const exit = yield* boundary
        .withTransaction(
          enlist(boundary, participant).pipe(Effect.andThen(Effect.fail("body failed"))),
        )
        .pipe(
          // oxlint-disable-next-line effecttsgo/catch-to-or-else-succeed -- Pin the recovery behavior of Effect.catch itself.
          Effect.catch(() => Effect.succeed("recovered")),
          Effect.exit,
        );

      expect(
        Exit.isFailure(exit) && Array.filter(exit.cause.reasons, Cause.isDieReason),
      ).toContainEqual(
        expect.objectContaining({ defect: expect.objectContaining({ errors: [defect] }) }),
      );
    }).pipe(Effect.provide(MemoryStorage.layerProtocol())),
  ));

test("enlist rejects a captured draft after the transaction ends", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const boundary = yield* currentOwner;
      const captured = yield* boundary.withTransaction(Effect.context());
      const participant = { onCommit: () => {}, onRollback: () => {} };

      const exit = yield* enlist(boundary, participant).pipe(
        Effect.provideContext(captured),
        Effect.exit,
      );

      expect(Exit.isFailure(exit) && Cause.findErrorOption(exit.cause)).toMatchObject({
        _tag: "Some",
        value: {
          _tag: "MemoryEnlistFault",
          message: "Enlisting requires the active memory owner fiber",
        },
      });
    }).pipe(Effect.provide(MemoryStorage.layerProtocol())),
  ));

test("memory participants commit before wakes are published", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const calls: string[] = [];

      const owner = yield* makeBoundary(
        { entries: new Map(), children: new Map(), deadlines: [] },
        () =>
          Effect.sync(() => {
            calls.push("wake");
          }),
      );

      const participant = {
        onCommit: () => {
          calls.push("commit");
        },
        onRollback: () => {
          calls.push("rollback");
        },
      };

      yield* owner.withTransaction(
        owner.enlist(participant).pipe(Effect.andThen(owner.changed([sink.id]))),
      );
      expect(calls).toEqual(["commit", "wake"]);
    }),
  ));

test("a failing memory commit hook rolls back participants and storage", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const hookFailure = new SqlError.SqlError({
        reason: new SqlError.ConnectionError({ cause: undefined, message: "hook failed" }),
      });

      const calls: string[] = [];

      const owner = yield* makeBoundary(
        { entries: new Map(), children: new Map(), deadlines: [] },
        () =>
          Effect.sync(() => {
            calls.push("wake");
          }),
      );

      const participant = {
        onCommit: () => {
          calls.push("commit");
        },
        onRollback: () => {
          calls.push("rollback");
        },
      };

      yield* owner.hooks.beforeCommit(() => Effect.fail(hookFailure));

      const exit = yield* owner
        .withTransaction(
          Effect.gen(function* () {
            yield* owner.enlist(participant);
            yield* owner.records.write("state", "new");
            yield* owner.changed([sink.id]);
          }),
        )
        .pipe(Effect.exit);

      expect(Exit.isFailure(exit) && Result.getOrThrow(Cause.findDefect(exit.cause))).toBe(
        hookFailure,
      );
      expect(calls).toEqual(["rollback"]);
      expect(yield* owner.records.read("state")).toEqual(Option.none());
    }).pipe(Effect.scoped),
  ));

test("a publish defect leaves participants and storage committed", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const defect = new Error("publication failed");
      const calls: string[] = [];

      const owner = yield* makeBoundary(
        { entries: new Map(), children: new Map(), deadlines: [] },
        () => Effect.die(defect),
      );

      const participant = {
        onCommit: () => {
          calls.push("commit");
        },
        onRollback: () => {
          calls.push("rollback");
        },
      };

      const exit = yield* owner
        .withTransaction(
          Effect.gen(function* () {
            yield* owner.enlist(participant);
            yield* owner.records.write("state", "new");
            yield* owner.changed([sink.id]);
          }),
        )
        .pipe(Effect.exit);

      expect(Exit.isFailure(exit) && Result.getOrThrow(Cause.findDefect(exit.cause))).toBe(defect);
      expect(calls).toEqual(["commit"]);
      expect(yield* owner.records.read("state")).toEqual(Option.some("new"));
    }),
  ));

test("interrupt after the memory body succeeds cannot interrupt publication", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const publishing = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const calls: string[] = [];

      const owner = yield* makeBoundary(
        { entries: new Map(), children: new Map(), deadlines: [] },
        () =>
          Deferred.succeed(publishing, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
            Effect.tap(() =>
              Effect.sync(() => {
                calls.push("wake");
              }),
            ),
          ),
      );

      const participant = {
        onCommit: () => {
          calls.push("commit");
        },
        onRollback: () => {
          calls.push("rollback");
        },
      };

      const transaction = yield* owner
        .withTransaction(
          Effect.gen(function* () {
            yield* owner.enlist(participant);
            yield* owner.records.write("state", "new");
            yield* owner.changed([sink.id]);
          }),
        )
        .pipe(Effect.forkScoped);

      yield* Deferred.await(publishing);
      yield* Effect.withFiber((fiber) => Effect.sync(() => transaction.interruptUnsafe(fiber.id)));
      yield* Deferred.succeed(release, undefined);
      const exit = yield* Fiber.await(transaction);

      expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
      expect(calls).toEqual(["commit", "wake"]);
      expect(yield* owner.records.read("state")).toEqual(Option.some("new"));
    }).pipe(Effect.scoped, Effect.timeout("5 seconds")),
  ));

test("memory owner rejects inherited child-fiber use and separate owners", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const boundary = yield* currentOwner;
      const records = yield* currentRecords;
      yield* boundary.withTransaction(
        Effect.gen(function* () {
          const child = yield* records.write("state", "child").pipe(Effect.forkScoped);
          expect(Exit.isFailure(yield* Fiber.await(child))).toBe(true);

          const foreign = yield* Effect.gen(function* () {
            return yield* (yield* currentRecords).write("state", "foreign");
          }).pipe(Effect.provide(MemoryStorage.layerProtocol()), Effect.exit);

          expect(Exit.isFailure(foreign)).toBe(true);
        }),
      );
      expect(Option.isNone(yield* records.read("state"))).toBe(true);
    }).pipe(
      Effect.provide(MemoryStorage.layerProtocol()),
      Effect.scoped,
      Effect.timeout("5 seconds"),
    ),
  ));

test("memory outer owners serialize without losing stream output or records", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const boundary = yield* currentOwner;
      const records = yield* currentRecords;
      yield* Streams.create(sink);
      const held = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const entered = yield* Deferred.make<void>();

      const first = yield* boundary
        .withTransaction(
          Effect.gen(function* () {
            yield* Streams.append(sink, ["first"]);
            yield* records.write("state", "first");
            yield* Deferred.succeed(held, undefined);
            yield* Deferred.await(release);
          }),
        )
        .pipe(Effect.forkScoped);

      yield* Deferred.await(held);

      const second = yield* boundary
        .withTransaction(
          Effect.gen(function* () {
            yield* Deferred.succeed(entered, undefined);
            expect(Option.getOrThrow(yield* records.read("state"))).toBe("first");
            yield* Streams.append(sink, ["second"]);
            yield* records.write("state", "second");
          }),
        )
        .pipe(Effect.forkScoped);

      yield* turns;
      expect(yield* Deferred.isDone(entered)).toBe(false);
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(first);
      yield* Fiber.join(second);
      expect(Option.getOrThrow(yield* records.read("state"))).toBe("second");
      const batches = yield* Streams.read(sink).pipe(Stream.runCollect);
      expect(Array.flatMap(batches, (batch) => batch.items)).toEqual(["first", "second"]);
    }).pipe(
      Effect.provide(MemoryStorage.layerProtocol()),
      Effect.scoped,
      Effect.timeout("5 seconds"),
    ),
  ));
