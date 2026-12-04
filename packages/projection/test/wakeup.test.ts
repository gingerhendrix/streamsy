// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { layer } from "@effect/vitest";
import { asOwned } from "@streamsy/core/testing";
import { expect } from "vitest";
import { Array, Effect, Exit, Layer, Option, Schema, Scope } from "effect";
import { DurableState, MemoryStorage, type StorageShape, Streamsy, Frontier } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import type { Wakeup } from "@streamsy/cloudflare";
import { Projection, ProjectionWakeup } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";
import { currentStorage, withStorage } from "./support/owner-parts.ts";

class Files extends Streamsy.json<Files>()("Wakeup/Files", "users/:user/folders/:folderId/files", {
  params: { user: Schema.String, folderId: Schema.String },
  schema: Schema.String,
}) {}

class UserFrontier extends Frontier.stream<UserFrontier>()(
  "Wakeup/UserFrontier",
  "users/:user/wake",
  {
    params: { user: Schema.String },
  },
) {}

const filesFrontier = Projection.frontier({
  id: "files-wake",
  params: { user: Schema.String, folderId: Schema.String },
  input: Files,
  output: UserFrontier,
});

const folder = { user: "ann", folderId: "docs" };

/** One message for each read page, so each unit holds one source write. */
const host = () => {
  const local = memoryHost({ readLimit: 1 });

  return Protocol.bind(local, Streamsy.group(Files, UserFrontier)).pipe(Layer.provideMerge(local));
};

const ops = Effect.gen(function* () {
  const { items } = yield* (yield* UserFrontier).at({ user: "ann" }).collect();

  return Array.flatMap(items, (item) =>
    DurableState.isChange(item) ? [item.headers.operation] : [],
  );
});

layer(host())((it) => {
  it.effect("next answers now while a binding has work, and run drains it", () =>
    Effect.gen(function* () {
      const wakeup = yield* ProjectionWakeup.attach(filesFrontier, { limit: 2 });
      expect(wakeup.name).toBe("streamsy/projection/files-wake");

      // The source does not exist yet, so there is nothing to run.
      expect(Option.isNone(yield* wakeup.next)).toBe(true);

      const files = yield* Files;
      yield* files.at(folder).create();
      expect(Option.isSome(yield* wakeup.next)).toBe(true);

      yield* files.at(folder).append(["a"]);
      yield* files.at(folder).append(["b"]);
      yield* files.at(folder).append(["c"]);
      expect(Option.isSome(yield* wakeup.next)).toBe(true);

      // Three units and a limit of two: the run reports more work.
      expect(yield* wakeup.run).toEqual({ more: true });
      expect(yield* wakeup.run).toEqual({ more: false });
      expect(Option.isNone(yield* wakeup.next)).toBe(true);
      expect(yield* ops).toEqual(["upsert", "upsert", "upsert"]);
    }),
  );
});

layer(host())((it) => {
  it.effect("next sees a close with no body and a removed source", () =>
    Effect.gen(function* () {
      const wakeup = yield* ProjectionWakeup.attach(filesFrontier);
      const files = yield* Files;
      yield* files.at(folder).create();
      yield* files.at(folder).append(["a"]);

      yield* wakeup.run;
      expect(Option.isNone(yield* wakeup.next)).toBe(true);

      yield* files.at(folder).append([], { close: true });
      expect(Option.isSome(yield* wakeup.next)).toBe(true);
      yield* wakeup.run;
      expect(Option.isNone(yield* wakeup.next)).toBe(true);

      yield* files.at(folder).remove();
      expect(Option.isSome(yield* wakeup.next)).toBe(true);
      yield* wakeup.run;
      expect(Option.isNone(yield* wakeup.next)).toBe(true);
      expect(yield* ops).toEqual(["upsert", "upsert", "delete"]);
    }),
  );
});

layer(host())((it) => {
  it.effect("the definition fits the Cloudflare Wakeup shape", () =>
    Effect.gen(function* () {
      const wakeup: Wakeup<Files | UserFrontier | import("@streamsy/projection").CheckpointStore> =
        yield* ProjectionWakeup.attach(filesFrontier);

      expect(wakeup.retry).toBeDefined();
    }),
  );
});

layer(host())((it) => {
  it.effect(
    "closing a wakeup scope releases its commit subscription while storage stays alive",
    () =>
      Effect.gen(function* () {
        const storage = yield* currentStorage;
        let releases = 0;

        const observed: StorageShape = {
          ...storage,
          committed: Effect.tap(storage.committed, () =>
            Effect.addFinalizer(() =>
              Effect.sync(() => {
                releases += 1;
              }),
            ),
          ),
        };

        const scope = yield* Scope.fork(yield* Scope.Scope);

        // In-memory only: a durable mark would outlive the scope by design.
        const first = yield* ProjectionWakeup.attach(filesFrontier, { durable: false }).pipe(
          withStorage(observed),
          Scope.provide(scope),
        );

        yield* (yield* Files).at(folder).create();
        expect(Option.isSome(yield* first.next)).toBe(true);
        yield* Scope.close(scope, Exit.void);
        expect(releases).toBe(1);
        const second = yield* ProjectionWakeup.attach(filesFrontier, { durable: false });
        expect(Option.isNone(yield* second.next)).toBe(true);
        yield* (yield* Files).at(folder).append(["after shutdown"]);
        expect(Option.isSome(yield* second.next)).toBe(true);
        yield* second.run;
        expect(yield* ops).toEqual(["upsert"]);
      }),
  );
});

class RemoteFrontier extends Frontier.stream<RemoteFrontier>()(
  "Wakeup/RemoteFrontier",
  "remote-wake",
) {}

layer(
  host().pipe(
    // The types reject a trigger from another owner. `asOwned` stands for the two-host merge
    // that they cannot see, so the runtime check runs.
    Layer.provideMerge(
      asOwned(Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(RemoteFrontier))),
    ),
  ),
)((it) => {
  it.effect("a remote trigger dies at attach with its id and owner restriction", () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(
        ProjectionWakeup.attach(filesFrontier, { triggers: [RemoteFrontier] }),
      );

      expect(Exit.isFailure(exit) && String(exit.cause)).toContain("RangeError");
      expect(Exit.isFailure(exit) && String(exit.cause)).toContain(RemoteFrontier.address({}).id);
      expect(Exit.isFailure(exit) && String(exit.cause)).toContain(
        "ProjectionWakeup.attach accepts only triggers on its own storage owner",
      );
    }),
  );
});
