import { expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { SqlClient } from "effect/sql";
import { encodeRowKey } from "../../src/runtime/key.ts";
import { backendFor, client, createBackend, sqlite } from "../support/backends.ts";
import { storeContract } from "../support/store-contract.ts";
import { migrateBackend } from "../../src/sql/backend.ts";

storeContract(`${sqlite.name} Store`, (run) => Effect.flatMap(createBackend(sqlite), run));

it.live("migrates the SQLite tables idempotently", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* migrateBackend(sql);
    const backend = yield* backendFor(sql);
    const store = backend.store("a");
    const entry = { key: "row", row: { id: "row" } };

    yield* store.put("r", [entry]);
    yield* migrateBackend(sql);
    expect(yield* store.get("r", encodeRowKey(entry.key))).toEqual(entry);
  }).pipe(Effect.provide(client(sqlite))),
);
