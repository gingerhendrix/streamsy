import { Schema } from "effect";
import type { AppendResult } from "../protocol/results.ts";

/* oxlint-disable anti-slop/require-readable-spacing -- Keep these exports byte-identical to the CDC frontier declaration. */
/** "The stream holding this row reflects `stream` up to `offset`." Offsets of one source are fixed-width strings. `closed` is present when the source is closed. */
export const Frontier = Schema.Struct({
  stream: Schema.String,
  offset: Schema.String,
  closed: Schema.optionalKey(Schema.Literal(true)),
});
/** Spread into a State declaration's collections under any name. */
export const frontier = { schema: Frontier, key: "stream" } as const;
/* oxlint-enable anti-slop/require-readable-spacing */

export type Frontier = typeof Frontier.Type;

/**
 * "A reader sees this write once it reflects `stream` up to `offset`." A server answers one after
 * an append. It has the shape of a `Frontier` row, as a separate schema, so a collection declared
 * with `Token` is not taken for a frontier collection.
 */
export const Token = Schema.Struct({ stream: Schema.String, offset: Schema.String });

export type Token = typeof Token.Type;

/** The token of an append to `address`: its stream id and the tail after the write. */
export const token = (
  address: { readonly id: string },
  appended: Pick<AppendResult, "offset">,
): Token => Token.make({ stream: address.id, offset: appended.offset });
