import { withFrontier } from "./range.ts";
import { appendPinned } from "../outputs.ts";
/* oxlint-disable typescript/no-misused-spread -- CheckpointRecord is a Schema.Struct plain data record. */
import { Array, Effect, Option, Predicate, Record } from "effect";
import { ZERO_OFFSET } from "@streamsy/core";
import { MAX_PRODUCER_ID_LENGTH, fitKey } from "@streamsy/core/internal";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import {
  checkpointOwner,
  CheckpointStore,
  type CheckpointRecord,
  type CheckpointStoreApi,
} from "../checkpoint-store.ts";
import {
  ProjectionFault,
  TokenConflict,
  SupersededGeneration,
  InvalidRecord,
  OutputRejected,
  outputReason,
} from "../fault.ts";
import { make, type Emitted, type Accumulated, type OutputNames } from "./model.ts";
import { canonicalParams } from "../unit.ts";
import {
  beforeRecord,
  detailsOf,
  list,
  load,
  remove,
  retire,
  pin,
  withState,
  type ResolvedOutput,
} from "./internal.ts";

// Keep /v1 so existing output streams retain their producer identity and sequence state.
const PRODUCER_ID_SUFFIX = "/v1";

/**
 * The pinned tuple identity: the params join the id so two parameterisations never share a sequence.
 * An id within the storage limit is used as it is, because outputs already hold producer state under it.
 * A longer id becomes `<id>/v1/#<sha256 of the full id>`. A long projection id is cut by
 * code point so the result is at most the limit.
 */
export const producerId = (id: string, params: Record<string, string>): Effect.Effect<string> =>
  fitKey(
    `${id}${PRODUCER_ID_SUFFIX}${Record.keys(params).length === 0 ? "" : `/${canonicalParams(params)}`}`,
    MAX_PRODUCER_ID_LENGTH,
    `${id}${PRODUCER_ID_SUFFIX}/`,
  );

/** The head of one output. A missing output on the checkpoint's owner is created here. */
const prepareOutput = (
  output: ResolvedOutput,
  store: CheckpointStoreApi,
  beforeCreate: Effect.Effect<void, ProjectionFault>,
) => {
  const { wire, owner: outputOwner } = output.service;

  return wire.head(output.address.id).pipe(
    Effect.catchTag("StreamNotFound", (cause) =>
      outputOwner !== checkpointOwner(store)
        ? Effect.fail(cause)
        : beforeCreate.pipe(
            Effect.andThen(Streams.create(output.address)),
            Effect.provideService(StreamsWriter, wire),
            Effect.andThen(wire.head(output.address.id)),
          ),
    ),
    Effect.mapError((cause) =>
      Predicate.isTagged(cause, "ProjectionFault")
        ? cause
        : new ProjectionFault({
            phase: "pin",
            reason: outputReason(`Cannot prepare output ${output.address.id}`, cause),
          }),
    ),
  );
};

/** The pin write is the last save before the append, so its conflict is a pin failure. */
const asPin = (fault: ProjectionFault): ProjectionFault =>
  fault.phase === "checkpoint" && Predicate.isTagged(fault.reason, "TokenConflict")
    ? new ProjectionFault({ phase: "pin", reason: fault.reason })
    : fault;

export const producer = pin(
  make<Emitted<OutputNames> | Accumulated<unknown, OutputNames>, never, CheckpointStore>({
    name: "producer",
    guarantee: "effectively-once",
    remove,
    retire,
    list,
    load: (key) =>
      Effect.gen(function* () {
        const loaded = yield* load(key);

        if (Option.isSome(loaded.record)) {
          if (
            loaded.record.value.pending !== undefined &&
            loaded.record.value.pending.seqs === undefined
          )
            return yield* new ProjectionFault({
              phase: "load",
              reason: new InvalidRecord({
                message: "A producer pin must include output sequences",
              }),
            });

          for (const [name, position] of Record.toEntries(
            loaded.record.value.adapters.outputs ?? {},
          )) {
            if (position.epoch !== key.generation)
              return yield* new ProjectionFault({
                phase: "load",
                reason: new SupersededGeneration({
                  message: `Stored epoch ${position.epoch} of ${key.id}/${name} is not generation ${key.generation}`,
                }),
              });
          }
        }

        return loaded;
      }),
    apply: (request) =>
      Effect.gen(function* () {
        const owner = yield* CheckpointStore;
        const projection = request.key;
        const before = { record: beforeRecord(request), token: request.loaded.token };
        const { identity, adapters } = before.record;
        const streams = detailsOf(request).outputs;
        const positions = { ...adapters.outputs };

        for (const [name, position] of Record.toEntries(positions)) {
          if (position.epoch !== projection.generation)
            return yield* new ProjectionFault({
              phase: "load",
              reason: new SupersededGeneration({
                message: `Stored epoch ${position.epoch} of ${projection.id}/${name} is not generation ${projection.generation}`,
              }),
            });
        }

        const pending = before.record.pending;
        const result = yield* request.run;

        const processed = {
          items: Record.fromEntries(
            Array.map(Record.toEntries(result.outputs), ([name, output]) => [name, output.items]),
          ),
        };

        const seqs: Record<string, number> =
          pending === undefined
            ? Record.fromEntries(
                Array.map(
                  Array.filter(
                    Record.keys(streams),
                    (name) => (processed.items[name]?.length ?? 0) > 0,
                  ),
                  (name) => [name, positions[name]?.nextSeq ?? 0],
                ),
              )
            : (pending.seqs ?? {});

        // A changed handler may not silently omit a previously pinned output.
        for (const name of Record.keys(seqs)) {
          if (streams[name] === undefined || (processed.items[name]?.length ?? 0) === 0)
            return yield* new ProjectionFault({
              phase: "process",
              reason: new OutputRejected({ message: `Cannot reproduce pinned output ${name}` }),
            });
        }

        if (pending !== undefined) {
          for (const name of Record.keys(streams)) {
            if ((processed.items[name]?.length ?? 0) > 0 && seqs[name] === undefined)
              return yield* new ProjectionFault({
                phase: "process",
                reason: new OutputRejected({
                  message: `Cannot reproduce pinned unit: output ${name} has items that were not pinned`,
                }),
              });
          }
        }

        let token = before.token;

        if (pending === undefined && Record.keys(seqs).length > 0) {
          // The create and pin are separate operations. Check the fence before
          // creating a wrapped stream, even when the unit loaded token "0".
          const checkBeforeCreate = Effect.gen(function* () {
            const current = yield* owner.load(projection);

            if (current.token !== before.token)
              return yield* new ProjectionFault({
                phase: "pin",
                reason: new TokenConflict({
                  message: `Record for ${projection.id} changed before creating an output`,
                }),
              });

            return yield* Effect.void;
          });

          for (const [name, output] of Record.toEntries(streams)) {
            if (seqs[name] === undefined) continue;

            const head = yield* prepareOutput(
              output,
              owner,
              output.generation === undefined ? Effect.void : checkBeforeCreate,
            );

            if (head.closed)
              return yield* new ProjectionFault({
                phase: "pin",
                reason: new OutputRejected({ message: `Output ${output.address.id} is closed` }),
              });

            if (
              output.generation?.shared === false &&
              positions[name] === undefined &&
              head.nextOffset !== ZERO_OFFSET
            )
              return yield* new ProjectionFault({
                phase: "pin",
                reason: new OutputRejected({
                  message: `Generation-bound output ${output.address.id} must start empty and open`,
                }),
              });
            positions[name] = positions[name] ?? { epoch: projection.generation, nextSeq: 0 };
          }

          const pinned: CheckpointRecord = {
            identity,
            inputs: before.record.inputs,
            adapters: { outputs: { ...positions } },
            pending: {
              seqs,
              ranges: detailsOf(request).ranges,
            },
          };

          if (before.record.closed !== undefined)
            Object.assign(pinned, { closed: before.record.closed });

          if (before.record.state !== undefined)
            Object.assign(pinned, { state: before.record.state });
          token = yield* owner
            .compareAndSet(projection, before.token, pinned)
            .pipe(Effect.mapError(asPin));
        }

        const appendAs = yield* producerId(projection.id, projection.params);

        for (const [name, output] of Record.toEntries(streams)) {
          const seq = seqs[name];
          const items = processed.items[name] ?? [];

          // Every pinned output has items: the check above fails the unit otherwise.
          if (seq === undefined || !Array.isReadonlyArrayNonEmpty(items)) continue;
          yield* appendPinned(output.address, output.service.wire, items, {
            producerId: appendAs,
            producerEpoch: projection.generation,
            producerSeq: seq,
          });
          positions[name] = { epoch: projection.generation, nextSeq: seq + 1 };
        }

        const record: CheckpointRecord = {
          identity,
          inputs: request.next.inputs,
          adapters: Record.keys(positions).length === 0 ? adapters : { outputs: positions },
        };

        yield* owner.compareAndSet(
          projection,
          token,
          withState({ ...request.next, ...record }, result),
        );

        return yield* Effect.void;
      }),
  }),
).pipe(withFrontier);
