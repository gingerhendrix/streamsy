import { Frontier, Offset } from "@streamsy/core";
import { Array, Predicate, Schema } from "effect";
import type { Replica } from "./replica.ts";

export const Txid = Schema.TaggedStruct("Txid", { txid: Schema.String });

export type Txid = typeof Txid.Type;

/** A `Frontier.Token` from `@streamsy/core`, or a `Txid`. */
export const Confirmation = Schema.Union([Frontier.Token, Txid]);

export type Confirmation = typeof Confirmation.Type;

/**
 * The token streams that a replica can never know, when it can know none of the confirmations.
 * A replica knows its own stream's offset, and other streams only through a frontier collection.
 */
export function unknowable(
  replica: Replica,
  confirmations: ReadonlyArray<Confirmation>,
): ReadonlyArray<string> | undefined {
  if (replica.frontier !== undefined || confirmations.length === 0) return undefined;

  const streams: string[] = [];

  for (const confirmation of confirmations) {
    if (!("stream" in confirmation) || confirmation.stream === replica.id) return undefined;
    streams.push(confirmation.stream);
  }

  return streams;
}

/** A confirmation is reached on a replica. A `Txid` must have been seen since `since`. */
export function reachedOn(replica: Replica, confirmation: Confirmation, since: number): boolean {
  if (Predicate.isTagged(confirmation, "Txid"))
    return (replica.seen.get(confirmation.txid) ?? -1) >= since;

  const offset = replica.frontierOffset(confirmation.stream);

  return offset !== undefined && Offset.compare(offset, confirmation.offset) >= 0;
}

/**
 * Record the confirmations that a replica of the transaction has reached, and return whether
 * each one is reached on one or more of its replicas. `reached` only gains entries.
 */
export function confirmable(
  reached: Set<number>,
  replicas: Iterable<Replica>,
  confirmations: ReadonlyArray<Confirmation>,
  since: number,
): boolean {
  for (const replica of replicas)
    for (const [index, confirmation] of confirmations.entries())
      if (!reached.has(index) && reachedOn(replica, confirmation, since)) reached.add(index);

  return reached.size === confirmations.length;
}

/**
 * A written segment of a confirmable transaction drops when its replica reached one or more of
 * the confirmations. A `void` answer has none, so its segments drop at once.
 */
export function reachedAny(
  replica: Replica,
  confirmations: ReadonlyArray<Confirmation>,
  since: number,
): boolean {
  return (
    confirmations.length === 0 ||
    Array.some(confirmations, (confirmation) => reachedOn(replica, confirmation, since))
  );
}
