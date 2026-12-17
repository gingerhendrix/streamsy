export {
  StreamId,
  Offset,
  InputOffset,
  StreamsyOffset,
  ProducerId,
  StreamConfig,
  StreamLifecycle,
  StreamRecord,
  StoredMessage,
  ProducerState,
  MessageWindow,
  ChangeSnapshot,
  RecordPatch,
} from "./schema/index.ts";

export {
  StorageFault,
  TransportFault,
  StreamsFault,
  isStreamsFault,
  isRetryableFault,
  EncodeFault,
  DecodeFault,
  InvalidStreamParams,
} from "./fault.ts";

export { ZERO_OFFSET } from "./offset/index.ts";

export * from "./storage/index.ts";

export type {
  CreateOptions,
  ProducerOptions,
  AppendOptions,
  AppendCallOptions,
  TrimOptions,
  ReadOptions,
  ReadNextOptions,
  StartOffset,
} from "./protocol/options.ts";

export type {
  ReadMessage,
  ReadResult,
  ReadNextResult,
  HeadResult,
  TrimResult,
} from "./protocol/results.ts";

export { CreateResult, AppendResult } from "./protocol/results.ts";

export * from "./protocol/errors.ts";

export * as StreamAddress from "./toolkit/address.ts";

export * as DurableState from "./toolkit/durable-state.ts";

export * as Producer from "./toolkit/producer.ts";

export { Batch } from "./toolkit/streams.ts";

export type {
  LiveBatch,
  Folded,
  Collected,
  Decision,
  Decided,
  DecideSpec,
  ReadFailure,
  FollowFailure,
  AppendFailure,
  CreateFailure,
  HeadFailure,
  RemoveFailure,
  TrimFailure,
} from "./toolkit/streams.ts";

export * as Streamsy from "./streamsy.ts";

export * as Frontier from "./frontier.ts";
