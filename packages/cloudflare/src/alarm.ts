import { Context, Effect, Layer, Option } from "effect";

/**
 * The part of a Durable Object's storage that holds its one alarm.
 * `state.storage` and `ctx.storage` satisfy it.
 */
export interface AlarmStorage {
  getAlarm(): Promise<number | null>;
  setAlarm(scheduledTime: number): Promise<void>;
  deleteAlarm(): Promise<void>;
}

/**
 * The platform timer that `Wakeups` arms. In one object, exactly one
 * component writes the alarm. Provide one slot and let `Wakeups` own it.
 */
export class AlarmSlot extends Context.Service<
  AlarmSlot,
  {
    readonly current: Effect.Effect<Option.Option<number>>;
    readonly arm: (at: number) => Effect.Effect<void>;
    readonly clear: Effect.Effect<void>;
  }
>()("@streamsy/cloudflare/AlarmSlot") {
  /**
   * The object's native alarm. When no alarm is set, `current` reads `None`.
   * When a platform Promise rejects, the Effect dies.
   */
  static readonly native = (storage: AlarmStorage): Layer.Layer<AlarmSlot> =>
    Layer.succeed(AlarmSlot, {
      current: Effect.promise(() => storage.getAlarm()).pipe(Effect.map(Option.fromNullishOr)),
      arm: (at) => Effect.promise(() => storage.setAlarm(at)),
      clear: Effect.promise(() => storage.deleteAlarm()),
    });
}
