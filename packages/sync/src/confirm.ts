import { Frontier, Offset } from "@streamsy/core";
import { Predicate, Schema } from "effect";
import type { Replica } from "./replica.ts";

/** `Frontier.Token` from `@streamsy/core`, so a server can answer one without this package. */
export const Token = Frontier.Token;

export type Token = Frontier.Token;

/** `Frontier.token` from `@streamsy/core`. */
export const token = Frontier.token;

export const Txid = Schema.TaggedStruct("Txid", { txid: Schema.String });

export const Confirmation = Schema.Union([Token, Txid]);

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

/** A written segment must know at least one confirmation. Every known token must be reached. */
export function reached(
  replica: Replica,
  confirmations: ReadonlyArray<Confirmation>,
  wrote: boolean,
  since: number,
): boolean {
  if (confirmations.length === 0) return true;

  let known = false;

  for (const confirmation of confirmations) {
    if (Predicate.isTagged(confirmation, "Txid")) {
      known ||= (replica.seen.get(confirmation.txid) ?? -1) >= since;
    } else if ("stream" in confirmation) {
      const offset = replica.frontierOffset(confirmation.stream);

      if (offset === undefined) continue;

      if (Offset.compare(offset, confirmation.offset) < 0) return false;

      known = true;
    }
  }

  return known || !wrote;
}
