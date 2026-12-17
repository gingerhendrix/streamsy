import { Array, Order } from "effect";
import type {
  ProducerId,
  ProducerState,
  RecordPatch,
  StoredMessage,
  StreamId,
  StreamRecord,
} from "../../schema/index.ts";

export interface Entry {
  record: StreamRecord;
  messages: StoredMessage[];
  producers: Map<ProducerId, ProducerState>;
}

export interface State {
  entries: Map<StreamId, Entry>;
  children: Map<StreamId, Set<StreamId>>;
  deadlines: Array<{ at: number; streamId: StreamId }>;
}

/** `horizon` as a part of a record, absent when there is none. */
const horizonOf = ({ horizon }: Pick<StreamRecord, "horizon">) =>
  horizon === undefined ? {} : { horizon };

export const copyRecord = (record: StreamRecord): StreamRecord => ({
  id: record.id,
  currentOffset: record.currentOffset,
  config: { ...record.config },
  lifecycle: { ...record.lifecycle },
  ...horizonOf(record),
});

/** The record with another trim point, or with none. */
export const withHorizon = (
  { horizon: _horizon, ...record }: StreamRecord,
  next: Pick<StreamRecord, "horizon">,
): StreamRecord => ({ ...record, ...horizonOf(next) });

export const copyMessage = (message: StoredMessage): StoredMessage => ({
  offset: message.offset,
  timestamp: message.timestamp,
  data: new Uint8Array(message.data),
});

export function patchRecord(record: StreamRecord, patch: RecordPatch): StreamRecord {
  const config = { ...record.config, ...patch.config };
  const lifecycle = { ...record.lifecycle, ...patch.lifecycle };

  for (const key of patch.clear ?? []) {
    switch (key) {
      case "ttlSeconds":
        delete config.ttlSeconds;
        break;
      case "expiresAt":
        delete config.expiresAt;
        break;
      case "expiresAtMs":
        delete lifecycle.expiresAtMs;
        break;
      case "lastSeq":
        delete lifecycle.lastSeq;
        break;
    }
  }

  return {
    id: record.id,
    currentOffset: patch.currentOffset ?? record.currentOffset,
    config,
    lifecycle,
    ...horizonOf(record),
  };
}

export function indexDeadlines(state: State): void {
  state.deadlines = Array.sort(
    Array.flatMap([...state.entries.values()], ({ record }) =>
      record.lifecycle.softDeleted || record.lifecycle.expiresAtMs === undefined
        ? []
        : [{ at: record.lifecycle.expiresAtMs, streamId: record.id }],
    ),
    Order.make((a: { at: number; streamId: StreamId }, b: { at: number; streamId: StreamId }) => {
      const compared = a.at - b.at || a.streamId.localeCompare(b.streamId);

      return compared < 0 ? -1 : compared > 0 ? 1 : 0;
    }),
  );
}

/** A private transaction draft; no mutable stream data aliases the committed state. */
export const copyState = (state: State): State => ({
  entries: new Map(
    Array.map([...state.entries], ([id, entry]) => [
      id,
      {
        record: copyRecord(entry.record),
        messages: Array.map(entry.messages, copyMessage),
        producers: new Map(
          Array.map([...entry.producers], ([producerId, producer]) => [
            producerId,
            { epoch: producer.epoch, lastSeq: producer.lastSeq },
          ]),
        ),
      },
    ]),
  ),
  children: new Map(Array.map([...state.children], ([id, children]) => [id, new Set(children)])),
  deadlines: Array.map(state.deadlines, (deadline) => ({ ...deadline })),
});
