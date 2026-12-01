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
import { layer } from "../postgres-cdc.ts";
import { Service, type Failure, type Status } from "../run.ts";
import { dropSlot } from "../drop-slot.ts";

/** The part of `DurableObjectStorage` that the host uses. Pass `state.storage`. */
export interface HostStorage {
  get(key: string): Promise<Schema.Json | undefined>;
  put(key: string, value: Schema.Json): Promise<void>;
  getAlarm(): Promise<number | null>;
  setAlarm(scheduledTime: number): Promise<void>;
  deleteAlarm(): Promise<void>;
}

/** The options of `make`. */
export interface Options<Self, C extends Collections, E> {
  /** The object's `state.storage`. The host keeps its start flag and its alarm there. */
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
  /** Time between watchdog alarms. Default 1 minute. */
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
  /** Epoch milliseconds of the next watchdog alarm. */
  readonly alarmAt: number | null;
}

export interface Stopped {
  /** `kept` without `dropSlot`. `absent` when Postgres had no slot with this name. */
  readonly slot: "kept" | "dropped" | "absent";
}

export interface Host {
  /**
   * Start the connector when the stored flag is set. Call it in the object's constructor,
   * inside `blockConcurrencyWhile`. It logs a failure to start and leaves the retry to the alarm.
   */
  readonly resume: Effect.Effect<void>;
  /**
   * Set the flag, arm the alarm and start the connector. Restarts a connector whose state
   * is `failed`. Otherwise a second call changes nothing.
   */
  readonly start: Effect.Effect<void>;
  /**
   * Clear the flag and the alarm, and close the connector. With `dropSlot`, also drop the
   * replication slot, so Postgres keeps no WAL for it. The next start then takes a new snapshot.
   */
  readonly stop: (options?: {
    readonly dropSlot?: boolean;
  }) => Effect.Effect<Stopped, PostgresFault>;
  /**
   * The watchdog. Call it from the object's `alarm()`. While the flag is set, it starts the
   * connector if this instance runs none, then arms the next alarm.
   */
  readonly alarm: Effect.Effect<void>;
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
 * storage, so a new instance starts the connector again, and an alarm that creates that
 * instance when no request does.
 */
export const make = <Self, C extends Collections, E>(
  options: Options<Self, C, E>,
): Effect.Effect<Host> =>
  makeWith(options, {
    connector: layer(options.connector).pipe(Layer.provide(options.storageLayer)),
    dropSlot: dropSlot(options.connector.url, options.connector.slot),
  });

/** `make` over its parts. The host's tests replace the connector and the slot drop. */
export const makeWith = <E>(options: HostOptions, parts: Parts<E>): Effect.Effect<Host> =>
  Effect.gen(function* () {
    const { storage } = options;
    const key = options.key ?? "postgres-cdc/host";

    const alarmEvery = Duration.toMillis(
      Duration.fromInputUnsafe(options.alarmEvery ?? "1 minute"),
    );

    const startedAt = yield* Clock.currentTimeMillis;
    // start, stop, resume and alarm interleave at each await. One runs at a time.
    const lock = yield* Semaphore.make(1);

    let current: Running | undefined;

    const read = Effect.promise(() => storage.get(key)).pipe(
      Effect.map((value) =>
        Option.getOrElse(Schema.decodeUnknownOption(HostRecord)(value), () => stopped),
      ),
    );

    const write = (record: HostRecord) => Effect.promise(() => storage.put(key, record));

    const arm = Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;

      yield* Effect.promise(() => storage.setAlarm(now + alarmEvery));
    });

    const armIfUnset = Effect.promise(() => storage.getAlarm()).pipe(
      Effect.flatMap((at) => (at === null ? arm : Effect.void)),
    );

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

    /** A failure to build leaves the flag set, so the next alarm tries again. */
    const logged = (reason: StartReason) =>
      ensure(reason).pipe(
        Effect.catch((error) => Effect.logWarning("PostgresCdc host could not start", error)),
      );

    return {
      resume: Effect.gen(function* () {
        if (!(yield* read).running) return;
        yield* logged("resume");
        yield* armIfUnset;
      }).pipe(Semaphore.withPermit(lock), Effect.withSpan("CdcHost.resume")),
      start: Effect.gen(function* () {
        const record = yield* read;

        // Set the flag and the alarm first. If the build fails, the alarm tries again.
        if (!record.running) yield* write({ running: true, lastStart: record.lastStart });
        yield* armIfUnset;

        if (current !== undefined && (yield* observe(current)).state === "failed") yield* close;
        yield* logged("start");
      }).pipe(Semaphore.withPermit(lock), Effect.withSpan("CdcHost.start")),
      stop: Effect.fn("CdcHost.stop")(function* (stop?: { readonly dropSlot?: boolean }) {
        yield* write({ running: false, lastStart: (yield* read).lastStart });
        yield* Effect.promise(() => storage.deleteAlarm());
        yield* close;

        if (stop?.dropSlot !== true) return { slot: "kept" as const };

        return { slot: yield* parts.dropSlot };
      }, Semaphore.withPermit(lock)),
      alarm: Effect.gen(function* () {
        // `stop` cleared the flag. Do not start, and do not arm the next alarm.
        if (!(yield* read).running) return;
        yield* logged("alarm").pipe(Effect.ensuring(arm));
      }).pipe(Semaphore.withPermit(lock), Effect.withSpan("CdcHost.alarm")),
      status: Effect.gen(function* () {
        const record = yield* read;
        const now = yield* Clock.currentTimeMillis;
        const alarmAt = yield* Effect.promise(() => storage.getAlarm());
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
  });
