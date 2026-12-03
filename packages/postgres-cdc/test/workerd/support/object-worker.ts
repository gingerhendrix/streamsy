/* oxlint-disable effecttsgo/async-function -- The Worker's fetch is a Promise-native platform callback. */
/**
 * `CdcHost` inside a `StreamsyObject`, beside the built-in `streamsy/expiry` wakeup. The
 * connector is a fake that reports `streaming`, so the test needs no Postgres. `FastObject`
 * runs the watchdog every second, `SlowObject` every ten minutes.
 */
import { Array, Context, Effect, Layer, Option, Stream } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import { StreamsyObject } from "@streamsy/cloudflare";
import { routes as protocolRoutes } from "@streamsy/http/adapter";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { CdcHost } from "../../../src/cloudflare.ts";
import { layerWith } from "../../../src/cloudflare/host.ts";
import { initialStatus, Service } from "../../../src/run.ts";

/** The parts of `DurableObjectNamespace` that the Worker uses. */
interface ObjectId {
  readonly name?: string;
}

interface Namespace {
  idFromName(name: string): ObjectId;
  get(id: ObjectId): { fetch(request: Request): Promise<Response> };
}

interface Env {
  readonly FAST: Namespace;
  readonly SLOW: Namespace;
}

/** The object's native alarm, for the test to read. */
class Alarm extends Context.Service<Alarm, Effect.Effect<number | null>>()("CdcObjectTest/Alarm") {}

const connector = Layer.succeed(
  Service,
  Service.of({
    status: Effect.succeed({ ...initialStatus, state: "streaming", generation: Option.some(1) }),
    changes: Stream.empty,
    await: Effect.never,
  }),
);

const app = Layer.mergeAll(
  protocolRoutes({ prefix: "/streams" }),
  HttpRouter.add(
    "POST",
    "/cdc/start",
    Effect.gen(function* () {
      yield* (yield* CdcHost.Host).start;

      return HttpServerResponse.text("started");
    }),
  ),
  HttpRouter.add(
    "POST",
    "/cdc/stop",
    Effect.gen(function* () {
      return HttpServerResponse.jsonUnsafe(yield* (yield* CdcHost.Host).stop());
    }).pipe(Effect.orDie),
  ),
  HttpRouter.add(
    "GET",
    "/cdc/status",
    Effect.gen(function* () {
      return HttpServerResponse.jsonUnsafe({
        report: yield* (yield* CdcHost.Host).status,
        alarm: yield* yield* Alarm,
      });
    }),
  ),
);

const objectClass = (alarmEvery: number) =>
  StreamsyObject.make<
    Env,
    Layer.Success<ReturnType<typeof DurableObjectStorage.layerProtocol>> | CdcHost.Host | Alarm
  >({
    app,
    layer: (state) =>
      Layer.mergeAll(
        DurableObjectStorage.layerProtocol({ client: { storage: state.storage } }),
        layerWith(
          { storage: state.storage, alarmEvery },
          { connector, dropSlot: Effect.succeed("absent") },
        ),
        Layer.succeed(
          Alarm,
          Effect.promise(() => state.storage.getAlarm()),
        ),
      ),
    wakeups: [CdcHost.wakeup],
  });

export class FastObject extends objectClass(1_000) {}

export class SlowObject extends objectClass(600_000) {}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const [, kind = "", ...rest] = url.pathname.split("/");
    const namespace = kind === "fast" ? env.FAST : env.SLOW;
    const forwarded = new Request(new URL(`/${Array.join(rest, "/")}${url.search}`, url), request);

    return namespace.get(namespace.idFromName("cdc")).fetch(forwarded);
  },
};
