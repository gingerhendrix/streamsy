import type { DurableState } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Input } from "@streamsy/views";
import type { Effect, Schema } from "effect";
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

export interface Mutation<A, E, R = never> {
  readonly name: string;
  readonly args?: ArgCodecs;
  /**
   * The schema of a refusal. A failure that it accepts reverts the rows at once. The engine
   * retries every other failure with the same txid. Use `Schema.Never` when nothing is a refusal.
   */
  readonly error: Schema.Top;
  readonly optimistic: (tx: Tx, args: A) => void;
  readonly send: (args: A, context: { readonly txid: string }) => Effect.Effect<Answer, E, R>;
}

export function mutation<
  // oxlint-disable-next-line typescript/no-generated-empty-object-type -- A mutation can omit the argument codecs.
  const C extends ArgCodecs = Record<never, never>,
  E = never,
  R = never,
>(definition: Mutation<Args<NoInfer<C>>, E, R> & { readonly args?: C }): Mutation<Args<C>, E, R> {
  return definition;
}

/** A mutation has left the overlay and its commit has been published. */
export type Settled = void;
