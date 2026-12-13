/* oxlint-disable typescript/no-misused-spread -- CheckpointRecord is a Schema.Struct plain data record. */
import { appendPinned } from "../outputs.ts";
import { Array, Effect, Option, Predicate, Record } from "effect";
import { ZERO_OFFSET } from "@streamsy/core";
import { MAX_PRODUCER_ID_LENGTH, fitKey } from "@streamsy/core/internal";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  type CheckpointRecord,
  type CheckpointStoreApi,
  type ProjectionKey,
} from "../checkpoint-store.ts";
import {
  ProjectionFault,
  TokenConflict,
  SupersededGeneration,
  InvalidRecord,
  OutputRejected,
  outputReason,
} from "../fault.ts";
import type { Emitted, Accumulated, OutputNames, Pending } from "./model.ts";
import { canonicalParams } from "../unit.ts";
import { beforeRecord, load, withState, type ResolvedOutput } from "./internal.ts";
import { pinnedUnit } from "./at-least-once.ts";
import { isFrontierCollection } from "../frontier.ts";
import { recordOwnedStreams } from "../routed-outputs.ts";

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
      outputOwner !== store.owner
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

/** Any State output whose `stream` collection is a frontier collection is a frontier stream. */
const isFrontierStream = (output: ResolvedOutput) =>
  Predicate.hasProperty(output.address, "collections") &&
  Predicate.hasProperty(output.address.collections, "stream") &&
  isFrontierCollection(output.address.collections.stream);

/** The pin write is the last save before the append, so its conflict is a pin failure. */
const asPin = (fault: ProjectionFault): ProjectionFault =>
  fault.phase === "checkpoint" && Predicate.isTagged(fault.reason, "TokenConflict")
    ? new ProjectionFault({ phase: "pin", reason: fault.reason })
    : fault;

/** The emit kinds' load: a pinned unit must carry its output sequences, at this generation. */
export const loadProducer = (key: ProjectionKey) =>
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

      for (const [name, position] of Record.toEntries(loaded.record.value.adapters.outputs ?? {})) {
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
  });

/**
 * The emit kinds' default: pin the input range and the output producer positions before the
 * append, append under the producer tuple, then save. A retry appends no item twice.
 *
 * With `pinFirst`, the pin is written before the handler runs, as `applyAtLeastOnce` does, so a
 * handler with external effects sees the same unit on a retry. Its outputs must then be known
 * before the handler: `request.knownOutputs` names them. A `process` with a frontier stream
 * takes this order.
 */
export const applyProducer = (
  request: Pending<Emitted<OutputNames> | Accumulated<unknown, OutputNames>>,
  pinFirst = false,
) =>
  Effect.gen(function* () {
    const owner = yield* CheckpointStore;
    const projection = request.key;
    const before = { record: beforeRecord(request), token: request.loaded.token };
    const { identity, adapters } = before.record;
    const streams = request.outputs;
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
    // The pin that a retry of this unit reads. A sequence that is moved past an earlier
    // binding's rows is saved in it before the append.
    let pinned: CheckpointRecord = before.record;

    /** The next producer sequence of each named output that a new pin claims. */
    const claim = (names: ReadonlyArray<string>): Record<string, number> =>
      Record.fromEntries(
        Array.map(
          Array.filter(names, (name) => streams[name] !== undefined),
          (name) => [name, positions[name]?.nextSeq ?? 0],
        ),
      );

    /** Prepare each claimed output, then pin the range and the claimed sequences. */
    const pin = (seqs: Record<string, number>) =>
      Effect.gen(function* () {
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
            head.offset !== ZERO_OFFSET
          )
            return yield* new ProjectionFault({
              phase: "pin",
              reason: new OutputRejected({
                message: `Generation-bound output ${output.address.id} must start empty and open`,
              }),
            });
          positions[name] = positions[name] ?? { epoch: projection.generation, nextSeq: 0 };
        }

        pinned = {
          identity,
          inputs: before.record.inputs,
          // A `process` unit with no frontier rows claims no output and keeps its adapters.
          adapters: Record.keys(positions).length === 0 ? adapters : { outputs: { ...positions } },
          pending: { ...pinnedUnit(request), seqs },
        };

        if (before.record.closed !== undefined)
          Object.assign(pinned, { closed: before.record.closed });

        if (before.record.state !== undefined)
          Object.assign(pinned, { state: before.record.state });

        const saved = yield* owner
          .compareAndSet(projection, before.token, pinned)
          .pipe(Effect.mapError(asPin));

        // Not in the pin's transaction: a record missed here is added by a later pin.
        yield* recordOwnedStreams(
          owner,
          projection,
          Array.filter(Record.toEntries(streams), ([name]) => seqs[name] !== undefined),
          false,
        );

        return saved;
      });

    let token = before.token;
    let seqs: Record<string, number> = pending?.seqs ?? {};

    // A `process` pins every unit, even one with no frontier rows, before its handler runs.
    if (pinFirst && pending === undefined) {
      seqs = claim(request.knownOutputs ?? []);
      token = yield* pin(seqs);
    }

    const result = yield* request.run;

    const processed = {
      items: Record.fromEntries(
        Array.map(Record.toEntries(result.outputs), ([name, output]) => [name, output.items]),
      ),
    };

    const hasItems = (name: string) => (processed.items[name]?.length ?? 0) > 0;

    if (!pinFirst && pending === undefined)
      seqs = claim(Array.filter(Record.keys(streams), hasItems));

    // A changed handler may not silently omit a previously pinned output.
    for (const name of Record.keys(seqs)) {
      if (streams[name] === undefined || !hasItems(name))
        return yield* new ProjectionFault({
          phase: "handler",
          reason: new OutputRejected({ message: `Cannot reproduce pinned output ${name}` }),
        });
    }

    if (pending !== undefined || pinFirst) {
      for (const name of Record.keys(streams)) {
        if (hasItems(name) && seqs[name] === undefined)
          return yield* new ProjectionFault({
            phase: "handler",
            reason: new OutputRejected({
              message: `Cannot reproduce pinned unit: output ${name} has items that were not pinned`,
            }),
          });
      }
    }

    if (!pinFirst && pending === undefined && Record.keys(seqs).length > 0)
      token = yield* pin(seqs);

    const appendAs = yield* producerId(projection.id, projection.params);

    const append = (
      output: ResolvedOutput,
      items: Array.NonEmptyReadonlyArray<unknown>,
      seq: number,
    ) =>
      appendPinned(output.address, output.service.wire, items, {
        producerId: appendAs,
        producerEpoch: projection.generation,
        producerSeq: seq,
      });

    for (const [name, output] of Record.toEntries(streams)) {
      let seq = seqs[name];
      const items = processed.items[name] ?? [];

      // Every pinned output has items: the check above fails the unit otherwise.
      if (seq === undefined || !Array.isReadonlyArrayNonEmpty(items)) continue;
      const appended = yield* append(output, items, seq);

      // A binding that was forgotten, for example by `Projection.forget`, starts again at
      // sequence 0 under the same producer id and epoch. A frontier stream that holds the earlier
      // binding's sequence answers `Duplicate` for a row that this binding never wrote: this
      // attempt pinned the sequence, or the stream is already past it. Move the sequence past the
      // stream's and pin it before appending again. A frontier row is the latest position of its
      // source, so it is safe to write again. Other outputs keep dropping those sequences.
      if (
        Predicate.isTagged(appended, "Duplicate") &&
        isFrontierStream(output) &&
        (pending === undefined || appended.producerSeq > seq)
      ) {
        seq = appended.producerSeq + 1;
        seqs = { ...seqs, [name]: seq };

        const moved: CheckpointRecord = {
          ...pinned,
          adapters: {
            outputs: {
              ...pinned.adapters.outputs,
              [name]: { epoch: projection.generation, nextSeq: seq },
            },
          },
          pending: { ...(pinned.pending ?? pinnedUnit(request)), seqs },
        };

        token = yield* owner.compareAndSet(projection, token, moved).pipe(Effect.mapError(asPin));
        pinned = moved;
        yield* append(output, items, seq);
      }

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
  });
