export { CurrentOwner, isForeignOwner } from "./owner.ts";

/** The adapter parts of a StorageOwner, and the constructor an adapter builds it with. */
export {
  buildStorageOwner,
  decorateOwner,
  memoryEnlist,
  newOwnerId,
  OwnerBackend,
  OwnerSlot,
  ownerParts,
  type MemoryBackend,
  type OwnerOptions,
  type OwnerParts,
  type OwnerPatch,
  type SqlBackend,
} from "./storage-owner.ts";

/** Internal composition contract between storage hosts and the projection checkpoint store. */
export { OWNER_RECORDS_LIST_UNSUPPORTED, type OwnerRecordsApi } from "./owner-records.ts";

/** The producer id limit of storage, shared with projection producer ids. */
export { MAX_PRODUCER_ID_LENGTH } from "./limits.ts";

/** Hashes a key over a storage limit. Projection producer ids and SQL owner keys use it. */
export { fitKey } from "./fit-key.ts";

/** Internal contract between storage hosts and durable projection marks. */
export { commitHookRegistry, type CommitHook, type CommitHooksApi } from "./commit-hooks.ts";

export {
  type MarkFailure,
  type PendingMark,
  type ProjectionMarkSummary,
  type ProjectionMarksApi,
} from "./projection-marks.ts";

/** The parameter names from the route grammar, shared with projection binding. */
export { compileSegments } from "../toolkit/route-internal.ts";

export { memoryProjectionMarks } from "../storage/memory/marks.ts";

export { MemoryEnlistFault, type TransactionParticipant } from "../storage/memory/boundary.ts";

/** Storage message offsets, and the trim point, consumed by projection reads. */
export { attachOffsets, horizonOf, keepHorizon, offsetsOf } from "./read-offsets.ts";

/** Typed message decoding shared by the toolkit and projection reads. */
export { decodeMessage } from "../toolkit/read-message.ts";

/** Wire envelope for StateTable's schema-independent index. */
export { decodeStateWire } from "../toolkit/state-wire.ts";

/** Typed failures for stream params bound inside an Effect. */
export { resolveParams, throwInvalidStreamParams } from "./stream-params.ts";

/** Bind a stream, projection, State table or view declaration: `singleton` or `at(params)`. */
export { bindDeclaration, type Bindable } from "./bind-declaration.ts";

/** True when a stream route is a template route whose template names no parameter. */
export { isSingletonRoute } from "../toolkit/route-internal.ts";

/** Live cursors shared by the HTTP read paths in `@streamsy/http`. */
export { generateCursor, CURSOR_EPOCH_MS, CURSOR_INTERVAL_MS } from "../policy/cursor-generator.ts";

/** Create option checks shared by storage and the remote client in `@streamsy/http`. */
export { validateCreateOptions } from "../policy/create-validation.ts";

/** Stream group binding and checks shared by `Http.routes` and `RemoteStreams.layer`. */
export { bind, checkStreams, type Identifiers } from "../toolkit/streamsy.ts";

/** Offset guards shared by the HTTP read and append paths. */
export { isStreamsyOffset, isValid as isValidOffset } from "../offset/index.ts";

/** The tail of a Streamsy stream that nothing was appended to. Callers use `"-1"`. */
export { ZERO_OFFSET } from "../offset/index.ts";

/** Where `ReplacePrefix` puts its head, the trim point that it sets, and an earlier one's reach. */
export { headOffset, isReplacedThrough, trimPoint } from "../offset/index.ts";

/** The memory `StorageOwner` layer, without the protocol layer on top. */
export { layer as memoryStorageLayer, type MemoryOptions } from "../storage/memory/layer.ts";

/** One `Streamsy.Owned` marker for each service of a union. */
export type { OwnedEach } from "../toolkit/streamsy.ts";

/** The `streamsy.*` span attribute keys, shared by core protocol spans and projection passes. */
export {
  ProjectionGenerationAttribute,
  ProjectionIdAttribute,
  ProjectionInputsAttribute,
  ProjectionParamsAttribute,
  StreamIdAttribute,
} from "./span-attributes.ts";
