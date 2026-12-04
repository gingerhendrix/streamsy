import { expect, layer } from "@effect/vitest";
import { SqliteClient } from "@effect/sql-sqlite-bun";
import { Context, Effect, Layer, Option, Schema, Stream } from "effect";
import { type StorageFault, type StorageOwner, Streamsy } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import type { SqlClient, SqlError } from "effect/sql";
import { BunStorage } from "@streamsy/storage/bun";
import { SqlStorage } from "@streamsy/storage";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { currentStorage } from "./support/owner-parts.ts";

class Notes extends Streamsy.json<Notes>()("StorageFamilies/Notes", "notes", {
  schema: Schema.String,
}) {}

const group = Streamsy.group(Notes);

const options = { client: { filename: ":memory:" } };

const bun = BunStorage.layer(group, options);

const sql = SqlStorage.layer(Streamsy.group(Notes), {
  client: SqliteClient.make({ filename: ":memory:" }),
});

for (const [index, host] of [
  bun,
  BunStorage.layer(Streamsy.group(Notes), options),
  sql,
].entries()) {
  layer(host)((it) => {
    it.effect(
      `Bun and SQL stream layers share storage without exporting the generic pair (${index})`,
      () =>
        Effect.gen(function* () {
          const context = yield* Effect.context<StorageOwner | Notes>();
          expect(Option.isNone(Context.getOption(context, StreamsReader))).toBe(true);
          expect(Option.isNone(Context.getOption(context, StreamsWriter))).toBe(true);
          const notes = (yield* Notes).singleton;
          yield* notes.create();
          yield* notes.append(["hello"]);

          expect(Option.isSome(yield* (yield* currentStorage).record(Notes.address().id))).toBe(
            true,
          );
          expect((yield* Stream.runCollect(notes.read()))[0]?.items).toEqual(["hello"]);
        }),
    );
  });
}

type Assignability<To> = <From>(value: From) => From extends To ? 1 : 2;

type Equal<A, B> = Assignability<A> extends Assignability<B> ? true : false;

type HostOutputs = StorageOwner | SqlClient.SqlClient;

const bunExact: Equal<
  Layer.Success<typeof bun>,
  HostOutputs | Notes | Streamsy.Owned<Notes>
> = true;

const bunRequirements: Equal<Layer.Services<typeof bun>, never> = true;

const bunErrors: Equal<Layer.Error<typeof bun>, StorageFault> = true;

const rawSql = SqlStorage.layer(group, { client: SqliteClient.make({ filename: ":memory:" }) });

const sqlExact: Equal<
  Layer.Success<typeof rawSql>,
  HostOutputs | Notes | Streamsy.Owned<Notes>
> = true;

const sqlRequirements: Equal<Layer.Services<typeof rawSql>, never> = true;

const sqlErrors: Equal<Layer.Error<typeof rawSql>, StorageFault | SqlError.SqlError> = true;

function exactDurable(durableOptions: DurableObjectStorage.Options) {
  const host = DurableObjectStorage.layer(group, durableOptions);

  const outputs: Equal<
    Layer.Success<typeof host>,
    HostOutputs | Notes | Streamsy.Owned<Notes>
  > = true;

  const requirements: Equal<Layer.Services<typeof host>, never> = true;
  const errors: Equal<Layer.Error<typeof host>, StorageFault> = true;

  return [outputs, requirements, errors];
}

void [bunExact, bunRequirements, bunErrors, sqlExact, sqlRequirements, sqlErrors, exactDurable];
