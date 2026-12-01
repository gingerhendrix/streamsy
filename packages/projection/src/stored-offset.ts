import { Effect, Schema } from "effect";
import { StreamsyOffset } from "@streamsy/core";
import { ProjectionFault, InvalidRecord } from "./fault.ts";

/**
 * Projection state keeps input offsets as the strings a Streamsy reader returned. Check one
 * where it goes back into a read or an append; a value that fails is a corrupt record.
 */
export const storedOffset = (
  value: string,
  fault: {
    readonly phase: ProjectionFault["phase"];
    readonly input?: string;
    readonly what: string;
  },
): Effect.Effect<StreamsyOffset, ProjectionFault> =>
  Schema.decodeEffect(StreamsyOffset)(value).pipe(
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
