/* oxlint-disable effecttsgo/async-function -- Worker and Durable Object fetch and alarm hooks are Promise-native platform callbacks. */
/**
 * One Durable Object runs `PostgresCdc.layer` over `DurableObjectStorage`, hosted by
 * `CdcHost` from `@streamsy/postgres-cdc/cloudflare`. Every request needs
 * `authorization: Bearer <CDC_TOKEN>`.
 *
 * - `POST /start` sets the stored start flag, arms the watchdog and starts the connector.
 * - `GET /status` returns the host's report. It does not read the output stream.
 * - `GET /rows` returns the replicated rows. It reads the whole output stream.
 * - `POST /stop` clears the flag and the watchdog and closes the connector.
 *   `POST /stop?drop-slot=1` also drops the replication slot.
 *
 * The constructor resumes the connector when the flag is set, so a new instance of the
 * object resumes from `PostgresCdc.Slots`. The host's watchdog is a `Wakeup`, run by
 * `Wakeups` from `@streamsy/cloudflare` over the object's alarm. It is due every
 * CDC_ALARM_MS (default one minute) while the flag is set, and the alarm creates that
 * instance when no request does.
 */
import type {
  DurableObjectNamespace,
  DurableObjectState,
  Request as WorkerRequest,
  Response as WorkerResponse,
} from "@cloudflare/workers-types";
import { AlarmSlot, Wakeups } from "@streamsy/cloudflare";
import { CdcHost } from "@streamsy/postgres-cdc/cloudflare";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { Effect, Layer, ManagedRuntime, Scope } from "effect";
import { connectorOptions, rows, streams } from "./cdc.ts";

export interface Env {
  readonly CDC: DurableObjectNamespace;
  /** The Postgres connection string. Set it as a secret. */
  readonly CDC_URL: string;
  /** Every request must send `authorization: Bearer <CDC_TOKEN>`. Set it as a secret. */
  readonly CDC_TOKEN?: string;
  /** The replication slot. Default `app_changes_slot`. */
  readonly CDC_SLOT?: string;
  /** Alarm period in ms. Default 60000. */
  readonly CDC_ALARM_MS?: string;
  /** A label for the deployed code. `/status` returns it, which tells old code from new after a deploy. */
  readonly CDC_VERSION?: string;
}

const encoder = new TextEncoder();

/** Compare the bearer token in constant time. */
const authorized = (request: Request, token: string) => {
  const sent = encoder.encode(request.headers.get("authorization") ?? "");
  const expected = encoder.encode(`Bearer ${token}`);

  return sent.byteLength === expected.byteLength && crypto.subtle.timingSafeEqual(sent, expected);
};

export class CdcObject {
  /** The object's stream storage. The connector and `/rows` share it. */
  private readonly storage;
  private readonly host: CdcHost.Host;
  /** The one alarm writer in this object. It runs the host's watchdog. */
  private readonly scheduler: Promise<{ readonly alarm: Effect.Effect<void> }>;

  constructor(
    ctx: DurableObjectState,
    private readonly env: Env,
  ) {
    this.storage = ManagedRuntime.make(
      DurableObjectStorage.layer(streams, { client: { storage: ctx.storage } }),
    );
    this.host = Effect.runSync(
      CdcHost.make({
        storage: ctx.storage,
        connector: connectorOptions(env.CDC_URL, env.CDC_SLOT ?? "app_changes_slot"),
        storageLayer: Layer.effectContext(this.storage.contextEffect),
        alarmEvery: Number(env.CDC_ALARM_MS ?? 60_000),
        version: env.CDC_VERSION,
      }),
    );
    // The scheduler lives as long as the instance, so its scope is never closed.
    this.scheduler = Effect.runPromise(
      Wakeups.make([this.host.wakeup]).pipe(
        // oxlint-disable-next-line effecttsgo/strict-effect-provide -- The class constructor is the entry point of a hand-written Durable Object.
        Effect.provide(AlarmSlot.native(ctx.storage)),
        Effect.provideService(Scope.Scope, Scope.makeUnsafe()),
      ),
    );
    // A new instance starts the connector again when `POST /start` set the flag.
    void ctx.blockConcurrencyWhile(async () => {
      await this.scheduler;
      await Effect.runPromise(this.host.resume);
    });
  }

  async alarm() {
    await Effect.runPromise((await this.scheduler).alarm);
  }

  async fetch(request: Request): Promise<Response> {
    // These routes start and stop replication and can drop the slot. Refuse every
    // request until a token is configured.
    const token = this.env.CDC_TOKEN;

    if (token === undefined || token === "")
      return new Response("Set the CDC_TOKEN secret to use this Worker", { status: 503 });

    if (!authorized(request, token)) return new Response("Unauthorized", { status: 401 });

    const url = new URL(request.url);

    try {
      if (url.pathname === "/start" && request.method === "POST")
        await Effect.runPromise(this.host.start);

      if (url.pathname === "/stop" && request.method === "POST")
        return Response.json(
          await Effect.runPromise(
            this.host.stop({ dropSlot: url.searchParams.get("drop-slot") === "1" }),
          ),
        );

      if (url.pathname === "/rows") return Response.json(await this.storage.runPromise(rows));

      return Response.json(await Effect.runPromise(this.host.status));
    } catch (cause) {
      const error = cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause);

      return Response.json({ error }, { status: 500 });
    }
  }
}

export default {
  async fetch(request: WorkerRequest, env: Env): Promise<WorkerResponse> {
    return env.CDC.get(env.CDC.idFromName("cdc")).fetch(request);
  },
};
