import {
  Cause,
  Clock,
  Context,
  Duration,
  Effect,
  Exit,
  Layer,
  Option,
  Schema,
  Scope,
  Semaphore,
} from "effect";
import type { PostgresFault } from "../errors.ts";
import type { Collections, Options as ConnectorOptions } from "../options.ts";
import type { Slots } from "../output.ts";
import { layer as connectorLayer } from "../postgres-cdc.ts";
import { Service, type Failure, type Status } from "../run.ts";
import { dropSlot } from "../drop-slot.ts";

/**
 * The part of `DurableObjectStorage` that the host uses. Pass `state.storage`. The host
 * never writes the object's alarm. The scheduler that runs `Host.wakeup` owns it.
 */
export interface HostStorage {
  get(key: string): Promise<Schema.Json | undefined>;
  put(key: string, value: Schema.Json): Promise<void>;
}

/**
 * The scheduler services that `Host.wakeup` receives through `bind`. `Wakeups` from
 * `@streamsy/cloudflare` passes a value with these members and more.
 */
export interface WakeupHost {
  /** Recompute the object's alarm from every registered wakeup's next deadline. */
  readonly reconcile: Effect.Effect<void>;
}

/**
 * The host's watchdog as a `Wakeup` of `@streamsy/cloudflare`. The type is a structural
 * copy, so this package does not depend on `@streamsy/cloudflare`. Register it with
 * `Wakeups.make([host.wakeup])`, or with `wakeups: [CdcHost.wakeup]` on `StreamsyObject.make`.
 */
export interface Wakeup {
  /** `streamsy/postgres-cdc/<key>`, unique for each host in one object. */
  readonly name: string;
  /** One `alarmEvery` after the last check while the start flag is set. None when it is clear. */
  readonly next: Effect.Effect<Option.Option<number>>;
  /** Start the connector if this instance runs none. It never fails. */
  readonly run: Effect.Effect<void>;
  /** The scheduler calls it once when it acquires the wakeup. */
  readonly bind: (host: WakeupHost) => Effect.Effect<void>;
}

/** The options of `make`. */
export interface Options<Self, C extends Collections, E> {
  /** The object's `state.storage`. The host keeps its start flag there. */
  readonly storage: HostStorage;
  /**
   * The connector's own options, as `PostgresCdc.layer` takes them. The host builds
   * `PostgresCdc.layer(connector)` at each start, and `stop` drops `connector.slot`
   * on `connector.url`.
   */
  readonly connector: ConnectorOptions<Self, C>;
  /**
   * The storage of the connector's output and slot record, for example
   * `DurableObjectStorage.layer(streams, { client: { storage: state.storage } })`.
   * The host builds it with the connector at each start and closes it at `stop`.
   */
  readonly storageLayer: Layer.Layer<Self | Slots, E>;
  /** Time between watchdog runs. Default 1 minute. */
  readonly alarmEvery?: Duration.Input;
  /** The storage key of the start flag. Default `postgres-cdc/host`. */
  readonly key?: string;
  /** A label for the deployed code, returned in `status`. It tells old code from new after a deploy. */
  readonly version?: string;
}

/** The options that `makeWith` reads. */
export type HostOptions = Pick<
  Options<unknown, Collections, unknown>,
  "storage" | "alarmEvery" | "key" | "version"
>;

/** What `make` builds from its options. Tests pass their own. */
export interface Parts<E> {
  /** The connector with its storage provided. Built at each start, closed at `stop`. */
  readonly connector: Layer.Layer<Service, E>;
  /** Drop the connector's slot. `stop({ dropSlot: true })` runs it after closing the connector. */
  readonly dropSlot: Effect.Effect<"dropped" | "absent", PostgresFault>;
}

const StartRecord = Schema.Struct({
  /** Epoch milliseconds. */
  at: Schema.Finite,
  reason: Schema.Literals(["start", "resume", "alarm"]),
});

/** The stored start flag, and the last time this object started the connector. */
const HostRecord = Schema.Struct({
  running: Schema.Boolean,
  lastStart: Schema.NullOr(StartRecord),
});

interface HostRecord extends Schema.Schema.Type<typeof HostRecord> {}

type StartReason = (typeof StartRecord.Type)["reason"];

/** A JSON value. Reading it queries the connector's memory and one storage key, not the output stream. */
export interface Report {
  /** The stored start flag. `start` sets it and `stop` clears it. */
  readonly running: boolean;
  /**
   * `stopped` when this instance runs no connector. `waiting-for-slot` when the connector
   * retries because another connection holds the slot (SQLSTATE 55006). Otherwise the
   * connector's own state.
   */
  readonly state: "stopped" | "waiting-for-slot" | Status["state"];
  readonly generation: number | null;
  /** End LSN of the last commit the output holds, as 16 hex digits. */
  readonly lsn: string | null;
  /**
   * The connector's last failure. `tag` is `Defect` when the connector's fiber died, for
   * example on a bad option, which the connector's own status does not record.
   */
  readonly failure: HostFailure | null;
  readonly instance: {
    /** Epoch milliseconds at which this instance made its host. */
    readonly startedAt: number;
    readonly uptimeMillis: number;
    readonly version: string | null;
  };
  readonly lastStart: typeof StartRecord.Type | null;
  /**
   * Epoch milliseconds of the next watchdog run. `null` when the flag is clear, or when no
   * scheduler runs `wakeup`. The object's alarm can be earlier, for another wakeup.
   */
  readonly alarmAt: number | null;
}

export interface Stopped {
  /** `kept` without `dropSlot`. `absent` when Postgres had no slot with this name. */
  readonly slot: "kept" | "dropped" | "absent";
}

export interface Host {
  /**
   * Start the connector when the stored flag is set. Call it in the object's constructor,
   * inside `blockConcurrencyWhile`. It logs a failure to start and leaves the retry to the
   * watchdog. `CdcHost.layer` calls it when it builds.
   */
  readonly resume: Effect.Effect<void>;
  /**
   * Set the flag, reconcile the scheduler so the watchdog is armed, and start the connector.
   * Restarts a connector whose state is `failed`. Otherwise a second call changes nothing.
   */
  readonly start: Effect.Effect<void>;
  /**
   * Clear the flag, reconcile the scheduler, and close the connector. The object's alarm
   * stays armed when another wakeup, such as stream expiry, still needs it. With `dropSlot`,
   * also drop the replication slot, so Postgres keeps no WAL for it. The next start then
   * takes a new snapshot.
   */
  readonly stop: (options?: {
    readonly dropSlot?: boolean;
  }) => Effect.Effect<Stopped, PostgresFault>;
  /**
   * The watchdog. While the flag is set, it is due one `alarmEvery` after the last check, and
   * its run starts the connector if this instance runs none. Register it with one scheduler
   * in the object. Without one, nothing arms the alarm and no watchdog runs.
   */
  readonly wakeup: Wakeup;
  readonly status: Effect.Effect<Report>;
}

const stopped: HostRecord = { running: false, lastStart: null };

/** A connector failure, or the defect that ended the connector's fiber. */
type HostFailure = Omit<Failure, "tag"> & { readonly tag: Failure["tag"] | "Defect" };

/** The connector this instance runs. `defect` is set when its fiber died. */
interface Running {
  readonly scope: Scope.Closeable;
  readonly service: typeof Service.Service;
  defect: HostFailure | undefined;
}

const defectMessage = (cause: Cause.Cause<unknown>) => {
  const defect = Cause.squash(cause);

  return defect instanceof Error ? defect.message : String(defect);
};

/** The connector's status, with a dead fiber reported as `failed`. */
const observe = (running: Running) =>
  Effect.map(running.service.status, (status) => ({
    state: running.defect === undefined ? reportedState(status) : ("failed" as const),
    generation: Option.getOrNull(status.generation),
    lsn: Option.getOrNull(status.lsn),
    failure: running.defect ?? Option.getOrNull(status.failure),
  }));

/** SQLSTATE `object_in_use`. */
const slotInUse = "55006";

/**
 * The reported state of a connector. A retried `object_in_use` failure means that another
 * connection holds the slot, as the old instance does for about 5 minutes after a deploy.
 */
const reportedState = (status: Status): Report["state"] =>
  status.state === "retrying" &&
  Option.exists(
    status.failure,
    (failure) => failure.tag === "PostgresFault" && failure.sqlState === slotInUse,
  )
    ? "waiting-for-slot"
    : status.state;

/**
 * A host for one connector in one Durable Object. It keeps a start flag in the object's
 * storage, so a new instance starts the connector again. Its `wakeup` keeps the object's
 * alarm armed while the flag is set, so the alarm creates that instance when no request does.
 */
export const make = <Self, C extends Collections, E>(
  options: Options<Self, C, E>,
): Effect.Effect<Host> =>
  makeWith(options, {
    connector: connectorLayer(options.connector).pipe(Layer.provide(options.storageLayer)),
    dropSlot: dropSlot(options.connector.url, options.connector.slot),
  });

/** `make` over its parts. The host's tests replace the connector and the slot drop. */
export const makeWith = <E>(options: HostOptions, parts: Parts<E>): Effect.Effect<Host> =>
  Effect.map(build(options, parts), ({ host }) => host);

/** The host, and the close of the connector it runs. `layer` closes it with its scope. */
const build = <E>(options: HostOptions, parts: Parts<E>) =>
  Effect.gen(function* () {
    const { storage } = options;
    const key = options.key ?? "postgres-cdc/host";

    const alarmEvery = Duration.toMillis(
      Duration.fromInputUnsafe(options.alarmEvery ?? "1 minute"),
    );

    const startedAt = yield* Clock.currentTimeMillis;
    // start, stop, resume and the watchdog interleave at each await. One runs at a time.
    const lock = yield* Semaphore.make(1);

    let current: Running | undefined;
    /** The scheduler that runs `wakeup`. Unset until it binds. */
    let scheduler: WakeupHost | undefined;
    /** The last watchdog check. The next one is due `alarmEvery` later. In memory only. */
    let lastCheck = startedAt;

    const read = Effect.promise(() => storage.get(key)).pipe(
      Effect.map((value) =>
        Option.getOrElse(Schema.decodeUnknownOption(HostRecord)(value), () => stopped),
      ),
    );

    const write = (record: HostRecord) => Effect.promise(() => storage.put(key, record));

    const reconcile = Effect.suspend(() => scheduler?.reconcile ?? Effect.void);

    const checked = Effect.map(Clock.currentTimeMillis, (now) => {
      lastCheck = now;
    });

    const close = Effect.suspend(() => {
      const running = current;
      current = undefined;

      return running ? Scope.close(running.scope, Exit.void) : Effect.void;
    });

    /**
     * The connector records only typed failures. Record a defect that ends its fiber, so that
     * the status reports `failed` and `start` rebuilds it. Closing the scope ends the watch.
     */
    const watch = (running: Running) =>
      running.service.await.pipe(
        Effect.catchCause((cause) =>
          Cause.hasDies(cause)
            ? Effect.map(Clock.currentTimeMillis, (at) => {
                running.defect = {
                  at,
                  isRetryable: false,
                  tag: "Defect",
                  message: defectMessage(cause),
                };
              })
            : Effect.void,
        ),
        Effect.forkIn(running.scope),
      );

    /** Build the connector unless this instance already runs one. Record a real start. */
    const ensure = Effect.fnUntraced(function* (reason: StartReason) {
      if (current !== undefined) return;
      // One uninterruptible step from the new scope to `current`, so an interrupt cannot
      // leave a built connector that nothing closes. Only the build itself is interruptible,
      // and an interrupted or failed build closes its scope.
      yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const scope = yield* Scope.make();

          const context = yield* restore(Layer.buildWithScope(parts.connector, scope)).pipe(
            Effect.onError(() => Scope.close(scope, Exit.void)),
          );

          const running: Running = {
            scope,
            service: Context.get(context, Service),
            defect: undefined,
          };

          current = running;
          yield* watch(running);
        }),
      );
      yield* write({ running: true, lastStart: { at: yield* Clock.currentTimeMillis, reason } });
    });

    /** A failure to build leaves the flag set, so the next watchdog run tries again. */
    const logged = (reason: StartReason) =>
      ensure(reason).pipe(
        Effect.catch((error) => Effect.logWarning("PostgresCdc host could not start", error)),
      );

    const wakeup: Wakeup = {
      name: `streamsy/postgres-cdc/${key}`,
      next: Effect.map(read, (record) =>
        record.running ? Option.some(lastCheck + alarmEvery) : Option.none(),
      ),
      run: Effect.gen(function* () {
        // `stop` cleared the flag. Do not start.
        if ((yield* read).running) yield* logged("alarm");
      }).pipe(
        Effect.ensuring(checked),
        Semaphore.withPermit(lock),
        Effect.withSpan("CdcHost.wakeup"),
      ),
      bind: (host) =>
        Effect.sync(() => {
          scheduler = host;
        }),
    };

    const host: Host = {
      resume: Effect.gen(function* () {
        if (!(yield* read).running) return;
        yield* logged("resume");
      }).pipe(Semaphore.withPermit(lock), Effect.withSpan("CdcHost.resume")),
      start: Effect.gen(function* () {
        const record = yield* read;

        // Set the flag and arm the watchdog first. If the build fails, the watchdog tries again.
        if (!record.running) {
          yield* write({ running: true, lastStart: record.lastStart });
          yield* checked;
        }

        yield* reconcile;

        if (current !== undefined && (yield* observe(current)).state === "failed") yield* close;
        yield* logged("start");
      }).pipe(Semaphore.withPermit(lock), Effect.withSpan("CdcHost.start")),
      stop: Effect.fn("CdcHost.stop")(function* (stop?: { readonly dropSlot?: boolean }) {
        yield* write({ running: false, lastStart: (yield* read).lastStart });
        // The watchdog is no longer due. The scheduler keeps the alarm for its other wakeups.
        yield* reconcile;
        yield* close;

        if (stop?.dropSlot !== true) return { slot: "kept" as const };

        return { slot: yield* parts.dropSlot };
      }, Semaphore.withPermit(lock)),
      wakeup,
      status: Effect.gen(function* () {
        const record = yield* read;
        const now = yield* Clock.currentTimeMillis;
        const alarmAt = record.running && scheduler !== undefined ? lastCheck + alarmEvery : null;
        const connector = current === undefined ? undefined : yield* observe(current);

        return {
          running: record.running,
          state: connector?.state ?? "stopped",
          generation: connector?.generation ?? null,
          lsn: connector?.lsn ?? null,
          failure: connector?.failure ?? null,
          instance: {
            startedAt,
            uptimeMillis: now - startedAt,
            version: options.version ?? null,
          },
          lastStart: record.lastStart,
          alarmAt,
        };
      }).pipe(Effect.withSpan("CdcHost.status")),
    };

    return { host, close };
  });

/** The host in an object's context. `CdcHost.layer` provides it. */
export const Host = Context.Service<Host>("@streamsy/postgres-cdc/CdcHost");

/** The options of `layer`: those of `make`, with the storage taken from the context. */
export type LayerOptions<Self, C extends Collections> = Omit<
  Options<Self, C, never>,
  "storageLayer"
>;

/**
 * The host as a service, for a `StreamsyObject`'s `layer`. It builds the connector over the
 * output storage and slot record in its context, resumes when the stored flag is set, and
 * closes the connector with its scope. Register `wakeup` in the object's `wakeups`.
 */
export const layer = <Self, C extends Collections>(
  options: LayerOptions<Self, C>,
): Layer.Layer<Host, never, Self | Slots> =>
  Layer.unwrap(
    Effect.map(Effect.context<Self | Slots>(), (context) =>
      layerWith(options, {
        connector: connectorLayer(options.connector).pipe(
          Layer.provide(Layer.succeedContext(context)),
        ),
        dropSlot: dropSlot(options.connector.url, options.connector.slot),
      }),
    ),
  );

/** `layer` over its parts. The host's tests replace the connector and the slot drop. */
export const layerWith = <E>(options: HostOptions, parts: Parts<E>): Layer.Layer<Host> =>
  Layer.effect(
    Host,
    Effect.gen(function* () {
      const { host, close } = yield* build(options, parts);

      yield* Effect.addFinalizer(() => close);
      yield* host.resume;

      return host;
    }),
  );

/** The watchdog of the host in context, for `wakeups: [CdcHost.wakeup]`. */
export const wakeup: Effect.Effect<Wakeup, never, Host> = Effect.map(Host, (host) => host.wakeup);
