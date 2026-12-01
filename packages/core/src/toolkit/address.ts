import { Array, Data, Record as EffectRecord, Schema } from "effect";
import { StreamId } from "../schema/index.ts";
import {
  changeCodec,
  controlCodec,
  type Collections,
  type CollectionsDecodingServices,
  type CollectionsEncodedEvent,
  type CollectionsEncodingServices,
  type CollectionsEvent,
  type ValidCollections,
} from "./durable-state.ts";

/** Inert identity and codec. Constructing an address acquires no service or resource. */
export interface StreamAddress<A, RD = never, RE = never> {
  readonly _tag: "Json" | "Bytes";
  readonly id: StreamId;
  readonly contentType: string;
  readonly codec: Schema.Codec<A, string | Uint8Array, RD, RE>;
}

/** A JSON address whose items are the change events of its collections and State controls. */
export interface StateAddress<
  C extends Collections,
  RD = CollectionsDecodingServices<C>,
  RE = CollectionsEncodingServices<C>,
> extends StreamAddress<CollectionsEvent<C>, RD, RE> {
  readonly collections: C;
  /** Fail typed reads on changes to undeclared collections. */
  readonly strict?: boolean;
}

/** The address constructors. Each class owns the `_tag` of one address kind. */
const JsonAddress = Data.TaggedClass("Json");

const BytesAddress = Data.TaggedClass("Bytes");

export function json<A, I, RD, RE>(
  id: string,
  options: { readonly schema: Schema.Codec<A, I, RD, RE> },
): StreamAddress<A, RD, RE> {
  return new JsonAddress<Omit<StreamAddress<A, RD, RE>, "_tag">>({
    id: StreamId.make(id),
    contentType: "application/json",
    codec: Schema.fromJsonString(Schema.toCodecJson(options.schema)),
  });
}

/**
 * A stream of Durable State events for several collections. Each record
 * key is the `type` on the wire; each entry gives the value schema and the value
 * field that becomes the event `key`. The codec also decodes and encodes the
 * State control messages `snapshot-start`, `snapshot-end` and `reset`.
 * Typed reads skip changes to undeclared collections unless `strict` is true.
 */
export function state<const C extends Collections>(
  id: string,
  options: { readonly collections: C & ValidCollections<C>; readonly strict?: boolean },
): StateAddress<C> {
  const codecs = Array.map(EffectRecord.toEntries(options.collections), ([type, collection]) =>
    changeCodec({ schema: collection.schema, type }),
  );

  // SAFETY: `codecs` holds exactly one `changeCodec` codec per entry of
  // `options.collections`, each tagged with that entry's type literal, plus the
  // control codec, so the runtime union accepts precisely the events
  // `CollectionsEvent<C>` describes.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The invariant is stated in the comment above.
  const schema = Schema.Union([...codecs, controlCodec]) as Schema.Codec<
    CollectionsEvent<C>,
    CollectionsEncodedEvent<C>,
    CollectionsDecodingServices<C>,
    CollectionsEncodingServices<C>
  >;

  const address = json(id, { schema });

  const stateAddress = new JsonAddress<Omit<StateAddress<C>, "_tag">>({
    id: address.id,
    contentType: address.contentType,
    codec: address.codec,
    collections: options.collections,
  });

  if (options.strict !== undefined) Object.assign(stateAddress, { strict: options.strict });

  return stateAddress;
}

/** Items from one bytes append are joined into one stored message. */
export function bytes(
  id: string,
  options: { readonly contentType?: string } = {},
): StreamAddress<Uint8Array> {
  return new BytesAddress<Omit<StreamAddress<Uint8Array>, "_tag">>({
    id: StreamId.make(id),
    contentType: options.contentType ?? "application/octet-stream",
    codec: Schema.Uint8Array,
  });
}
