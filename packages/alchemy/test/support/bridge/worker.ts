/* oxlint-disable effecttsgo/async-function, effecttsgo/global-date, effecttsgo/global-date-in-effect, anti-slop/no-unknown-parameters, anti-slop/no-unsafe-dictionary-type, anti-slop/no-chained-type-assertions -- A workerd fixture: it keeps test state in raw Durable Object storage and stamps it with wall-clock time, which the test compares with its own clock. */
import * as Cloudflare from "@alchemy.run/cloudflare";
import { Effect, Exit, Layer, Option } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { MemoryStorage } from "@streamsy/core";
import { Wakeup } from "@streamsy/cloudflare/portable";
import * as Host from "../../../src/cloudflare.ts";

/** The part of Durable Object storage this fixture reads. */
interface FixtureStorage {
  get<A>(key: string): Promise<A | undefined>;
  put(key: string, value: unknown): Promise<void>;
  delete(key: string): Promise<boolean>;
  getAlarm(): Promise<number | null>;
  sql: { exec(query: string): { toArray(): Array<unknown> } };
}

const post = (path: `/${string}`, write: (url: URL) => Effect.Effect<void>) =>
  HttpRouter.add(
    "POST",
    path,
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      yield* write(new URL(request.url, "https://bridge.test"));

      return HttpServerResponse.empty({ status: 204 });
    }),
  );

/**
 * A shared-mode Alchemy object with three test wakeups. Their deadlines live
 * in the object's storage. Each run appends to `log`, which `/debug/state`
 * returns with the native alarm and Alchemy's callback rows.
 */
export class StreamsObject extends Cloudflare.DurableObject<StreamsObject>()(
  "Streams",
  Effect.map(Cloudflare.DurableObjectState, (state) =>
    Effect.gen(function* () {
      // SAFETY: state.raw.storage is a Durable Object storage, which has these methods.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY.
      const storage = state.raw.storage as unknown as FixtureStorage;

      const kv = {
        get: <A>(key: string) => Effect.promise(() => storage.get<A>(key)),
        put: (key: string, value: unknown) => Effect.promise(() => storage.put(key, value)),
        delete: (key: string) => Effect.promise(() => storage.delete(key)),
        log: (entry: Record<string, unknown>) =>
          Effect.promise(async () => {
            const log = (await storage.get<Array<unknown>>("log")) ?? [];
            await storage.put("log", [...log, { ...entry, at: Date.now() }]);
          }),
      };

      let hostReconcile: Effect.Effect<void> = Effect.void;

      // Ten bounded runs that each report more work.
      const burst = Wakeup.make({
        name: "test/burst",
        next: kv
          .get<number>("burstRemaining")
          .pipe(
            Effect.map((remaining) =>
              (remaining ?? 0) > 0 ? Option.some(0) : Option.none<number>(),
            ),
          ),
        run: Effect.gen(function* () {
          const remaining = (yield* kv.get<number>("burstRemaining")) ?? 0;
          yield* kv.put("burstRemaining", remaining - 1);
          yield* kv.log({ kind: "burst" });

          return { more: true };
        }),
      });

      const deadline = Wakeup.make({
        name: "test/deadline",
        next: kv.get<number>("deadline").pipe(Effect.map(Option.fromNullishOr)),
        run: Effect.gen(function* () {
          const due = yield* kv.get<number>("deadline");
          yield* kv.delete("deadline");
          yield* kv.log({ kind: "deadline", due });
        }),
      });

      // Forks a fiber inside the pass. It writes a deadline and reconciles after the pass ends.
      const detached = Wakeup.make({
        name: "test/detached",
        next: kv.get<number>("detachedAt").pipe(Effect.map(Option.fromNullishOr)),
        bind: (host) =>
          Effect.sync(() => {
            hostReconcile = host.reconcile;
          }),
        run: Effect.gen(function* () {
          yield* kv.delete("detachedAt");
          yield* Effect.gen(function* () {
            yield* Effect.sleep("300 millis");
            yield* kv.put("deadline", Date.now() + 1000);
            const exit = yield* Effect.exit(Effect.suspend(() => hostReconcile));
            yield* kv.log({ kind: "detached-reconcile", ok: Exit.isSuccess(exit) });
          }).pipe(Effect.forkDetach);
        }),
      });

      const app = Layer.mergeAll(
        HttpRouter.add(
          "GET",
          "/debug/state",
          Effect.promise(async () =>
            HttpServerResponse.jsonUnsafe({
              now: Date.now(),
              nativeAlarm: await storage.getAlarm(),
              jobs: storage.sql.exec("SELECT * FROM alchemy_alarm_callbacks").toArray(),
              log: (await storage.get("log")) ?? [],
            }),
          ),
        ),
        post("/debug/burst", (url) => kv.put("burstRemaining", Number(url.searchParams.get("n")))),
        post("/debug/detached", (url) =>
          kv.put("detachedAt", Date.now() + Number(url.searchParams.get("in"))),
        ),
      );

      return yield* Host.objectHandlers({
        app,
        layer: MemoryStorage.layerProtocol(),
        wakeups: [burst, deadline, detached],
      });
    }),
  ),
) {}

export default Cloudflare.Worker(
  "Server",
  { main: import.meta.url, compatibility: { date: "2026-07-30", flags: ["nodejs_compat"] } },
  Effect.gen(function* () {
    yield* StreamsObject;

    return { fetch: Effect.succeed(HttpServerResponse.text("bridge test worker")) };
  }),
);
