import { Data } from "effect";
import type { Offset } from "../schema/index.ts";

/** Payload-only messages exposed by the public protocol; storage owns offsets and timestamps. */
export interface ReadMessage {
  readonly data: Uint8Array;
}

export type CreateResult =
  | {
      readonly _tag: "Created";
      /** The tail of the stream; an after-exclusive read cursor. */
      readonly offset: Offset;
      readonly contentType: string;
      readonly closed: boolean;
    }
  | {
      readonly _tag: "Exists";
      /** The tail of the stream; an after-exclusive read cursor. */
      readonly offset: Offset;
      readonly contentType: string;
      readonly closed: boolean;
    };

export type AppendResult =
  | {
      readonly _tag: "Appended";
      /** Tail after this write; an after-exclusive read cursor. */ readonly offset: Offset;
      readonly producerEpoch?: number;
      readonly producerSeq?: number;
      readonly closed: boolean;
    }
  | {
      readonly _tag: "Duplicate";
      /** Current tail at acknowledgement, at or after the original write. */ readonly offset: Offset;
      readonly producerEpoch: number;
      readonly producerSeq: number;
      readonly closed: boolean;
    };

/** Constructors and matchers for the protocol results above. */
export const CreateResult = Data.taggedEnum<CreateResult>();

export const AppendResult = Data.taggedEnum<AppendResult>();

export interface TrimResult {
  /** How many messages were removed. 0 when there was nothing to remove. */
  readonly removed: number;
}

export interface ReadResult {
  readonly contentType: string;
  readonly messages: ReadonlyArray<ReadMessage>;
  readonly nextOffset: Offset;
  readonly upToDate: boolean;
  readonly closed: boolean;
}

export interface ReadNextResult extends ReadResult {
  readonly cursor: string;
  readonly timedOut: boolean;
}

export interface HeadResult {
  readonly contentType: string;
  /** The tail of the stream; an after-exclusive read cursor. */
  readonly offset: Offset;
  readonly ttlSeconds?: number;
  readonly expiresAt?: string;
  readonly closed: boolean;
}
