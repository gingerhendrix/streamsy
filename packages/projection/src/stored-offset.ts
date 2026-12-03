import { Effect, Schema } from "effect";
import { Offset } from "@streamsy/core";
import { ProjectionFault, InvalidRecord } from "./fault.ts";

/** The read start before a binding has read an input: the protocol's `-1`. */
export const START = "-1";

/**
 * The accepted offset of one input: an opaque `Offset` that a reader returned, or `"-1"`
 * before the binding has read the input. Compare two offsets of one stream with `compare`.
 * Do not parse them.
 */
export type InputOffset = Offset | typeof START;

/**
 * Decodes a stored input offset. Stored records keep plain strings, so a 0.17 record loads
 * unchanged. Any non-empty offset from any Durable Streams server passes.
 */
export const InputOffset = Schema.Union([Schema.Literal(START), Offset]);

export const isOffset = Schema.is(Offset);

/**
 * Projection tables can keep offsets as plain strings. Check one where it goes back into a
 * read or an append; a value that fails is a corrupt record.
 */
export const storedOffset = (value: string, fault: OffsetFault) =>
  decodeOffset(InputOffset, value, fault);

/** As `storedOffset`, for a position that must be past the start, such as an expected offset. */
export const knownOffset = (value: string, fault: OffsetFault) =>
  decodeOffset(Offset, value, fault);

interface OffsetFault {
  readonly phase: ProjectionFault["phase"];
  readonly input?: string;
  readonly what: string;
}

const decodeOffset = <A extends string>(
  schema: Schema.Codec<A, string>,
  value: string,
  fault: OffsetFault,
): Effect.Effect<A, ProjectionFault> =>
  Schema.decodeEffect(schema)(value).pipe(
    Effect.mapError((cause) => {
      const message = `${fault.what} is not a valid offset: ${value}`;

      return fault.input === undefined
        ? new ProjectionFault({ phase: fault.phase, reason: new InvalidRecord({ message, cause }) })
        : new ProjectionFault({
            phase: fault.phase,
            input: fault.input,
            reason: new InvalidRecord({ message, cause }),
          });
    }),
  );
