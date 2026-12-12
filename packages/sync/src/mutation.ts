import type { DurableState } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Input } from "@streamsy/views";
import { Schema } from "effect";
import type { Duration, Effect, Schedule, Scope } from "effect";
import type { Args, ArgCodecs } from "./query.ts";
import type { Confirmation } from "./confirm.ts";

export interface CollectionTx<Row> {
  readonly get: (key: string) => Row | undefined;
  readonly getMany: (keys: Iterable<string>) => Map<string, Row>;
  readonly list: () => ReadonlyArray<Row>;
  readonly upsert: (row: Row) => void;
  /** Patch a row if it exists. A missing row marks the run skipped. */
  readonly update: (key: string, patch: Partial<Row>) => void;
  readonly delete: (key: string) => void;
}

export type Collections<C extends DurableState.Collections> = {
  readonly [K in keyof C]: CollectionTx<C[K]["schema"]["Type"]>;
};

/**
 * The params argument of `tx.at`: optional for a singleton State stream, whose codec record
 * names no param, and required otherwise.
 */
export type TxParams<S extends Input> = [keyof S["paramCodecs"]] extends [never]
  ? [params?: StreamRoute.Params<S["paramCodecs"]>]
  : [params: StreamRoute.Params<S["paramCodecs"]>];

export interface Tx {
  /** The rows of one State stream. A singleton State stream takes no params: `tx.at(state)`. */
  readonly at: <S extends Input>(state: S, ...params: TxParams<S>) => Collections<S["collections"]>;
}

export type Answer = Confirmation | ReadonlyArray<Confirmation> | void;

/** The second argument of `send`. */
export interface SendContext {
  /** The same value on every attempt. Use it as the server's idempotency key. */
  readonly txid: string;
  /** 1 for the first attempt. */
  readonly attempt: number;
}

/** Which `send` errors the engine retries, and how often. */
export interface SendRetry {
  /**
   * Which errors that are not refusals to retry. Default: `isRetryableFault` from
   * `@streamsy/core`. Any other error ends the mutation with `MutationOutcomeUnknown`.
   */
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- A send error is untyped by design.
  readonly while?: (error: unknown) => boolean;
  /** Default: 5 exponential retries from 100 ms. */
  readonly schedule?: Schedule.Schedule<unknown>;
}

/** `E` is the refusal type, the only `send` error that `mutate` passes through. */
export interface Mutation<A, E = never, R = never> {
  readonly name: string;
  readonly args?: ArgCodecs;
  /**
   * The schema of a refusal. A failure that it accepts reverts the rows at once and is never
   * retried. Use `Schema.Never` when nothing is a refusal.
   */
  readonly error: Schema.Schema<E>;
  readonly optimistic: (tx: Tx, args: A) => void;
  /**
   * May fail with anything. Only a failure that `error` accepts reaches `mutate` as itself. Each
   * attempt runs in its own scope.
   */
  readonly send: (args: A, context: SendContext) => Effect.Effect<Answer, unknown, R | Scope.Scope>;
  /** Default: `Options.retry.send`. */
  readonly retry?: SendRetry;
  /**
   * How long to wait for the confirmation after the answer, in wall-clock time. If a held stream
   * is offline when the limit arrives, a new limit starts when that stream is back. Default:
   * `Options.confirmTimeout`. `Duration.infinity` waits with no limit.
   */
  readonly confirmTimeout?: Duration.Input;
}

export function mutation<
  // oxlint-disable-next-line typescript/no-generated-empty-object-type -- A mutation can omit the argument codecs.
  const C extends ArgCodecs = Record<never, never>,
  E extends Schema.Top = typeof Schema.Never,
  R = never,
>(definition: {
  readonly name: string;
  readonly args?: C;
  /** The schema of a refusal. Default `Schema.Never`: the server never refuses. */
  readonly error?: E;
  readonly optimistic: (tx: Tx, args: Args<NoInfer<C>>) => void;
  readonly send: (
    args: Args<NoInfer<C>>,
    context: SendContext,
  ) => Effect.Effect<Answer, unknown, R | Scope.Scope>;
  readonly retry?: SendRetry;
  readonly confirmTimeout?: Duration.Input;
}): Mutation<Args<C>, E["Type"], Exclude<R, Scope.Scope>> & {
  readonly args?: C;
  readonly error: E;
} {
  // SAFETY: `send` requires `R | Scope`, which equals `Exclude<R, Scope> | Scope` for every `R`.
  // TypeScript cannot reduce the conditional type while `R` is generic. Dropping `Scope` from `R`
  // keeps a send that requires only `Scope` from leaking it into `mutate`. The precise `args` and
  // `error` are the definition's own fields. Without `error`, `E` is its default
  // `typeof Schema.Never`, which is the schema filled in here.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Exclude on a generic R.
  return { ...definition, error: definition.error ?? Schema.Never } as Mutation<
    Args<C>,
    E["Type"],
    Exclude<R, Scope.Scope>
  > & {
    readonly args?: C;
    readonly error: E;
  };
}
