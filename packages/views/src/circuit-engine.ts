import { Array, Effect, Option, Predicate, type Schema } from "effect";
import { StorageFault } from "@streamsy/core";
import { ProjectionFault, type Slices } from "@streamsy/projection";
import type { SqlError } from "effect/sql";
import type { CircuitError } from "./circuit.ts";
import type { Backend } from "./backend.ts";
import { encodeRowKey } from "./runtime/key.ts";
import { dataFault } from "./sql/data-fault.ts";
import { type SqlEngine, type StateChange } from "./sql/engine.ts";
import { normalize } from "./sql/normalize.ts";
import type { MemoryEnlistFailure } from "./store.ts";
import { memoryEnlistMessage } from "./owner-backend.ts";
import type { AddressOf } from "./bound-input.ts";
import type { Input } from "./view.ts";

export const normalizeUnit = <E>(
  engine: SqlEngine,
  backend: Backend,
  prepareNamespace: Effect.Effect<string, E>,
  sources: ReadonlyMap<string, { readonly state: Input; readonly collection: string }>,
  batch: Slices<Readonly<Record<string, AddressOf<Input>>>>,
) =>
  Effect.gen(function* () {
    if (backend.validateSource !== undefined)
      for (const source of sources.keys()) {
        const failure = backend.validateSource(source);

        if (failure !== undefined) return yield* failure;
      }

    const namespace = yield* prepareNamespace;
    const store = backend.store(namespace);
    const changes: StateChange[] = [];

    const active = Array.flatMap([...sources], ([sourceId, input]) => {
      const slice = batch[input.state.key];

      return slice === undefined
        ? []
        : [{ sourceId, input, slice, markerKey: encodeRowKey(sourceId) }];
    });

    const snapshots = yield* store.getMany(
      "@snapshots",
      Array.map(active, ({ markerKey }) => markerKey),
    );

    for (const { sourceId, input, slice, markerKey } of active) {
      const source = Array.findFirst(
        engine.program.nodes,
        (node) => node.kind === "source" && node.sourceId === sourceId,
      );

      if (Option.isNone(source)) throw new TypeError(`Missing compiled source ${sourceId}`);
      const location = engine.program.locations.get(source.value.id);

      if (location === undefined) throw new Error(`Missing source location ${sourceId}`);
      changes.push(
        ...(yield* normalize(
          store,
          sourceId,
          source.value.id,
          input.collection,
          dataFault(location),
          slice.items,
          snapshots.has(markerKey),
        )),
      );
    }

    return { namespace, changes };
  });

type Wiring = Schema.SchemaError | MemoryEnlistFailure;

// Decoded params that do not re-encode, or no owner transaction: a codec or wiring bug.
const isWiring = (error: unknown): error is Wiring =>
  Predicate.isTagged(error, "SchemaError") || Predicate.isTagged(error, "MemoryEnlistFault");

const isSqlError = (error: unknown): error is SqlError.SqlError =>
  Predicate.isTagged(error, "SqlError");

// Postgres `undefined_table` and MySQL `ER_NO_SUCH_TABLE`. SQLite gives only the generic
// `SQLITE_ERROR` code, so its "no such table" message is checked instead.
const absentTableCodes: ReadonlySet<unknown> = new Set(["42P01", "ER_NO_SUCH_TABLE"]);

/** Whether the driver reports a table that does not exist. */
const isAbsentTable = (error: SqlError.SqlError): boolean => {
  const driver = error.reason.cause;

  return (
    (Predicate.hasProperty(driver, "code") && absentTableCodes.has(driver.code)) ||
    (driver instanceof Error && /no such table/i.test(driver.message))
  );
};

const circuitStateMessage = (error: SqlError.SqlError) =>
  isAbsentTable(error)
    ? "Cannot update circuit state: the operator tables do not exist. Run View.migrate at host startup"
    : "Cannot update circuit state";

/**
 * Map a unit's errors to `CircuitError`. A SQL error is a storage fault of the unit. A missing
 * owner transaction, or decoded params that do not re-encode, is a defect.
 */
export const circuitErrors = <A, E extends CircuitError, R>(
  body: Effect.Effect<A, E | SqlError.SqlError | Wiring, R>,
): Effect.Effect<A, E | ProjectionFault, R> =>
  body.pipe(
    Effect.catchIf(isWiring, (error) =>
      Effect.die(
        Predicate.isTagged(error, "MemoryEnlistFault") ? new Error(memoryEnlistMessage) : error,
      ),
    ),
    Effect.catchIf(isSqlError, (cause) =>
      Effect.fail(
        new ProjectionFault({
          phase: "handler",
          reason: new StorageFault({
            operation: "views.circuit",
            message: circuitStateMessage(cause),
            isRetryable: cause.isRetryable,
            cause,
          }),
        }),
      ),
    ),
  );
