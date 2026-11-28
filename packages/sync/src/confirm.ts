import { type AppendResult, compare } from "@streamsy/core";
import { Predicate, Schema } from "effect";
import type { Replica } from "./replica.ts";

export const Token = Schema.Struct({ stream: Schema.String, offset: Schema.String });

export type Token = typeof Token.Type;

export const Txid = Schema.TaggedStruct("Txid", { txid: Schema.String });

export const Receipt = Schema.TaggedStruct("Receipt", { txid: Schema.String });

export const Confirmation = Schema.Union([Token, Txid, Receipt]);

export type Confirmation = typeof Confirmation.Type;

export const token = (address: { readonly id: string }, appended: AppendResult): Token =>
  Token.make({ stream: address.id, offset: appended.offset });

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

      if (compare(offset, confirmation.offset) < 0) return false;

      known = true;
    }
  }

  return known || !wrote;
}
