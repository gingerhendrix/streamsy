import { Schema } from "effect";

/* oxlint-disable anti-slop/require-readable-spacing -- Keep these exports byte-identical to the CDC frontier declaration. */
/** "The stream holding this row reflects `stream` up to `offset`." Offsets of one source are fixed-width strings. */
export const Frontier = Schema.Struct({ stream: Schema.String, offset: Schema.String });
/** Spread into a State declaration's collections under any name. */
export const frontier = { schema: Frontier, key: "stream" } as const;
/* oxlint-enable anti-slop/require-readable-spacing */

export type Frontier = typeof Frontier.Type;
