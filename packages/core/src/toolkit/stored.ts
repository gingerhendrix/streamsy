import { Effect, Option, Predicate, Schema, Stream } from "effect";
import { EncodeFault, type StreamsFault } from "../fault.ts";
import { frameMessages } from "../policy/message-framer.ts";
import { InvalidTrimRequest } from "../protocol/errors.ts";
import type { ReplaceOptions, TrimOptions } from "../protocol/options.ts";
import type { Offset, StoredMessage, StreamsyOffset } from "../schema/index.ts";
import { HeadMessages, type HeadMessage } from "../storage/mutation.ts";
import type { StreamAddress } from "./address.ts";
import { decodeMessage } from "./read-message.ts";

let makeStored: <A>(item: A, offset: Offset) => Stored<A>;

/**
 * A message that is in the stream now. Only Streamsy makes these. `compact` copies one that
 * `replace` returns inside the database, byte for byte. A changed or spread copy is an ordinary
 * object, and it is written as a new message. So change an item by returning `{ item }`, and do
 * not mutate `item`: the copy would not see the change.
 */
export class Stored<A> {
  static {
    makeStored = (item, offset) => Object.freeze(new Stored(item, offset));
  }

  private constructor(
    readonly item: A,
    readonly offset: Offset,
  ) {}
}

export interface CompactOptions<A, E2, R> extends TrimOptions {
  /**
   * Gets the messages at or below `through`, oldest first, the messages that an earlier compact
   * stored included. Returns the messages to store in their place, in order. An empty stream
   * removes them all.
   *
   * - A `Stored` value that this call got is copied inside the database, byte for byte. If it is
   *   returned twice, it is stored twice.
   * - Any other value is a new message with its `item`. That includes `{ item }`, a changed or
   *   spread `Stored`, and a `Stored` from another stream or another call.
   *
   * It runs again when another trim or compact commits while it runs, so it must have no side
   * effects. The new messages are in memory until the write, and a copied one only as its offset.
   */
  readonly replace: (
    messages: Stream.Stream<Stored<A>>,
  ) => Stream.Stream<Stored<A> | { readonly item: A }, E2, R>;
}

/** The protocol form of a typed custom compact. It decodes the input and encodes new messages. */
export const replaceOptions = <A, RD, RE, E2, R>(
  address: StreamAddress<A, RD, RE>,
  { replace, through }: CompactOptions<A, E2, R>,
): ReplaceOptions<
  StreamsFault,
  StreamsFault | InvalidTrimRequest | EncodeFault | E2,
  RD | RE | R
> => ({
  through,
  replace: (messages) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const services = yield* Effect.context<RD>();
        // The messages of this run. A value with the same shape from elsewhere is not one.
        const sources = new WeakMap<object, StreamsyOffset>();
        let failure: StreamsFault | InvalidTrimRequest | undefined;

        const decode = Effect.fnUntraced(function* (message: StoredMessage) {
          const decoded = yield* Effect.option(decodeMessage(address, message, 0));
          const item = Option.flatten(decoded);

          if (Option.isNone(item))
            return yield* new InvalidTrimRequest({
              id: address.id,
              message: `The message at ${message.offset} does not decode`,
            });
          const stored = makeStored(item.value, message.offset);
          sources.set(stored, message.offset);

          return stored;
        });

        // `replace` gets no typed error, because it cannot do anything about a failed read. The
        // failure ends its input as a defect, and the output below fails with it in every case.
        const input = messages.pipe(
          Stream.mapEffect(decode),
          Stream.provideContext(services),
          Stream.catch((error) =>
            Stream.suspend(() => {
              failure = error;

              return Stream.die(error);
            }),
          ),
        );

        const failed = Stream.suspend(() =>
          failure === undefined ? Stream.empty : Stream.fail(failure),
        );

        return replace(input).pipe(
          Stream.mapEffect((message): Effect.Effect<HeadMessage, EncodeFault, RE> => {
            const offset = sources.get(message);

            return offset === undefined
              ? encode(address, message.item)
              : Effect.succeed(HeadMessages.Copy({ offset }));
          }),
          Stream.catchCause((cause) => Stream.concat(failed, Stream.failCause(cause))),
          Stream.concat(failed),
        );
      }),
    ),
});

/** A new message with `item`. */
const encode = <A, RD, RE>(
  address: StreamAddress<A, RD, RE>,
  item: A,
): Effect.Effect<HeadMessage, EncodeFault, RE> =>
  Schema.encodeEffect(address.codec)(item).pipe(
    Effect.mapError((cause) => new EncodeFault({ message: `Cannot encode ${address.id}`, cause })),
    Effect.map((encoded) => HeadMessages.Write({ data: messageBytes(address, encoded) })),
  );

/** The bytes that an append stores for one encoded item. */
const messageBytes = (
  address: StreamAddress<unknown, unknown, unknown>,
  encoded: string | Uint8Array,
): Uint8Array => {
  if (!Predicate.isString(encoded)) {
    if (encoded.byteLength === 0)
      throw new RangeError(`Cannot store an empty bytes item in ${address.id}`);

    return encoded;
  }

  // In an array, so that an item that is an array itself stays one message.
  const [data] = frameMessages(new TextEncoder().encode(`[${encoded}]`), "application/json");

  if (data === undefined) throw new Error("An encoded item is not a message");

  return data;
};
