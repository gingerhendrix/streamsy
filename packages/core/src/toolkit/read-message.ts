import { Effect, Option, Predicate, Record, Schema } from "effect";
import { DecodeFault } from "../fault.ts";
import type { ReadMessage } from "../protocol/results.ts";
import type { StreamAddress } from "./address.ts";
import { rawChange } from "./state-wire.ts";

const parseJson = Schema.decodeOption(Schema.fromJsonString(Schema.Unknown));

const decodeChange = Schema.decodeUnknownOption(rawChange);

const isUndeclaredChange = <A, RD, RE>(address: StreamAddress<A, RD, RE>, json: string) => {
  if (!("collections" in address) || !Predicate.isObject(address.collections)) return false;

  if ("strict" in address && address.strict === true) return false;

  const parsed = parseJson(json);

  if (Option.isNone(parsed)) return false;
  const value = parsed.value;

  // A malformed control must still fail even if the same object has change fields.
  if (Predicate.hasProperty(value, "headers") && Predicate.hasProperty(value.headers, "control"))
    return false;

  const change = decodeChange(value);

  return Option.isSome(change) && !Record.has(address.collections, change.value.type);
};

/** A decoded message, or None for a change outside a non-strict State address's collections. */
export const decodeMessage = <A, RD, RE>(
  address: StreamAddress<A, RD, RE>,
  message: ReadMessage,
  index: number,
): Effect.Effect<Option.Option<A>, DecodeFault, RD> => {
  const wire = Predicate.isTagged(address, "Json")
    ? new TextDecoder().decode(message.data)
    : message.data;

  return Schema.decodeEffect(address.codec)(wire).pipe(
    Effect.asSome,
    Effect.catch((cause) =>
      Predicate.isString(wire) && isUndeclaredChange(address, wire)
        ? Effect.succeedNone
        : Effect.fail(
            new DecodeFault({
              message: `Cannot decode ${address.id} at read message ${index}`,
              cause,
            }),
          ),
    ),
  );
};
