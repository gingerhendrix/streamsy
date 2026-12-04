import { BunFileSystem } from "@effect/platform-bun";
import { Effect, FileSystem, Layer } from "effect";
import { Streamsy } from "@streamsy/core";
import { BunStorage } from "@streamsy/storage/bun";
import { Fired, TimerFrontier, Timers } from "./streams.ts";

const streams = Streamsy.group(Timers, Fired, TimerFrontier);

/** The stream group on one SQLite file. Scope cleanup closes SQLite before removing its temporary directory. */
export const Storage = Layer.unwrap(
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const parent = new URL("../.data/", import.meta.url).pathname;
    yield* fs.makeDirectory(parent, { recursive: true });
    const directory = yield* fs.makeTempDirectoryScoped({ directory: parent, prefix: "run-" });

    return BunStorage.layer(streams, { client: { filename: `${directory}/streams.sqlite` } });
  }),
).pipe(Layer.provide(BunFileSystem.layer));
