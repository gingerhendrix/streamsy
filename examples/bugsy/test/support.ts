import { Effect, FileSystem, Path, Record, Schedule, Schema } from "effect";
import { HttpClient } from "effect/http";

export { post as postUrl, postCommand, readBoard } from "../scripts/support.ts";

import { post as postUrl } from "../scripts/support.ts";

export const scratchDirectory = (name: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: `${name}-` });

    return { directory, database: path.join(directory, "tracker.sqlite") };
  });

/**
 * Start the server on the SQLite file `database`. The child does not inherit `STREAMSY_PG_URL`
 * or `STREAMSY_MYSQL_URL`, so a database URL in the caller's environment cannot move it to
 * another store, and both URLs together cannot stop it with `StorageConfigConflict`.
 * `env` overrides the result; `undefined` unsets a name.
 */
export const startServer = (
  port: number,
  database: string,
  env: Readonly<Record<string, string | undefined>> = {},
) => {
  const merged: Readonly<Record<string, string | undefined>> = {
    ...process.env,
    PORT: String(port),
    BUGSY_DB: database,
    BUGSY_WORKSPACES: "acme,live",
    STREAMSY_PG_URL: undefined,
    STREAMSY_MYSQL_URL: undefined,
    ...env,
  };

  return Bun.spawn(["bun", "server/index.ts"], {
    cwd: Bun.fileURLToPath(new URL("..", import.meta.url)),
    env: Record.filter(merged, (value): value is string => value !== undefined),
    stdout: "pipe",
    stderr: "pipe",
  });
};

export const stopServer = (process: ReturnType<typeof startServer>) =>
  Effect.gen(function* () {
    process.kill("SIGTERM");
    yield* Effect.promise(() => process.exited);
  });

export const waitForServer = (baseUrl: string) =>
  HttpClient.get(baseUrl).pipe(
    Effect.flatMap((response) => (response.status === 200 ? Effect.void : new ServerStarting({}))),
    Effect.retry(Schedule.spaced("50 millis")),
    Effect.timeout("10 seconds"),
    Effect.asVoid,
  );

export const post = (baseUrl: string, path: string, body: Parameters<typeof postUrl>[1]) =>
  postUrl(`${baseUrl}${path}`, body);

class ServerStarting extends Schema.TaggedError<
  ServerStarting,
  { readonly brand: unique symbol }
>()("ServerStarting", {}) {}
