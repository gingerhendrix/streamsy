import { Array, Context, Effect, Layer } from "effect";
import { StorageOwner, type StorageFault } from "@streamsy/core";
import { OWNER_RECORDS_LIST_UNSUPPORTED, ownerParts } from "@streamsy/core/internal";
import { Protocol, StreamsWriter } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  type CheckpointStoreApi,
  type StoredBinding,
} from "./checkpoint-store.ts";
import { ProjectionFault, UnsupportedComposition } from "./fault.ts";
import { storedBindings } from "./inventory.ts";
import {
  cleanStream,
  streamOrder,
  type Retired,
  type RetiredStream,
  type StreamMode,
} from "./retire.ts";
import { inOwnerTransaction } from "./storage-fault.ts";
import { encodeKey } from "./unit.ts";

export interface DropOptions {
  /** Remove (the default) or close each stream that a binding's records say it owns. */
  readonly streams?: StreamMode;
}

/** One binding that `drop` retired. */
export interface Dropped extends Retired {
  readonly generation: number;
  /** The encoded params, as stored. */
  readonly params: Record<string, string>;
}

const TRIGGER_NAMESPACE = "streamsy.projection.trigger.v1";

// Close-only appends do not check the content type. Projection outputs are JSON.
const OUTPUT_CONTENT_TYPE = "application/json";

/** The pages of marks that one read removes. */
const MARK_PAGE = 100;

const fault = (cause: StorageFault) =>
  new ProjectionFault({
    phase: "checkpoint",
    reason:
      cause.operation === OWNER_RECORDS_LIST_UNSUPPORTED
        ? new UnsupportedComposition({ message: cause.message, cause })
        : cause,
  });

const unsupported = (message: string) =>
  new ProjectionFault({ phase: "checkpoint", reason: new UnsupportedComposition({ message }) });

/** Tombstone one binding and clean every stream its records name. */
const dropBinding = (
  store: CheckpointStoreApi,
  writer: StreamsWriter["Service"],
  id: string,
  { generation, params }: StoredBinding,
  mode: StreamMode,
) =>
  Effect.gen(function* (): Effect.fn.Return<Dropped, ProjectionFault> {
    if (store.retire === undefined)
      return yield* unsupported(`The checkpoint store cannot retire ${id}`);

    const key = { id, generation, params };
    const record = yield* store.retire(key);
    const routes = store.routes;
    const listed = routes === undefined ? [] : yield* routes.list(key);
    const streams: RetiredStream[] = [];

    for (const { output, streamId } of listed) {
      const result = yield* cleanStream(streamId, OUTPUT_CONTENT_TYPE, writer, mode);

      streams.push({ output, id: streamId, result });
    }

    if (routes !== undefined && mode === "remove" && listed.length > 0) yield* routes.clear(key);

    return { generation, params, record, streams: Array.sort(streams, streamOrder) };
  });

/**
 * Retire every binding of every generation of a projection id, from the store's records
 * alone, for a projection that has left the code. Each binding gets a retirement tombstone,
 * and the streams its records name are removed, or closed with `streams: "close"`. Then the
 * id's pending marks and trigger cursors on the storage owner are deleted.
 *
 * Stop every runner of the id first. `drop` runs no declaration's `cleanup`, so private
 * state such as state table rows stays. A binding that never committed a unit owns nothing
 * and is not dropped. Streams created before their binding kept records are not found:
 * retire such a binding with its declaration first.
 */
export const drop = Effect.fn("Projection.drop")(function* (
  projection: { readonly id: string },
  options?: DropOptions,
): Effect.fn.Return<ReadonlyArray<Dropped>, ProjectionFault, CheckpointStore | StorageOwner> {
  const { id } = projection;
  const mode = options?.streams ?? "remove";
  const store = yield* CheckpointStore;
  const owner = yield* StorageOwner;
  const { marks, records } = ownerParts(owner);
  const inTransaction = inOwnerTransaction(owner);

  const writer = yield* Effect.scoped(
    Effect.map(Layer.build(Protocol.layer()), (context) => Context.get(context, StreamsWriter)),
  );

  const dropped = yield* Effect.forEach(yield* storedBindings(id), (binding) =>
    inTransaction(dropBinding(store, writer, id, binding, mode)),
  );

  yield* inTransaction(
    Effect.gen(function* () {
      // A stopped mark is not due. Resume it so the pages below find every mark.
      yield* marks.resume(id);

      for (;;) {
        const due = yield* marks.due(id, Number.MAX_SAFE_INTEGER, MARK_PAGE);

        if (due.length === 0) break;
        yield* Effect.forEach(due, (mark) => marks.remove(id, mark.params), { discard: true });
      }

      // Every generation's cursors, and the cursors from before generations were in the key.
      const cursors = yield* records.list(`${encodeKey([TRIGGER_NAMESPACE, id]).slice(0, -1)},`);

      yield* Effect.forEach(cursors, ([key]) => records.remove(key), { discard: true });
    }).pipe(Effect.mapError(fault)),
  );

  return dropped;
});
