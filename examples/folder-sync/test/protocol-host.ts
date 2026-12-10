import { StorageFault, StorageOwner } from "@streamsy/core";
import { decorateOwner } from "@streamsy/core/internal";
import { BunHttpServer } from "@effect/platform-bun";
import { Http } from "@streamsy/http";
import { ConfigProvider, Effect, Layer } from "effect";
import { HttpRouter } from "effect/http";
import { ApiLive } from "../server/api.ts";
import { memoryBlobs } from "../server/blob-store.ts";
import { FileIndexLive } from "../server/file-index.ts";
import { IndexLive } from "../server/index-live.ts";
import { FolderStoreLive, Initialise } from "../server/folder-store.ts";
import { IndexApiLive } from "../server/index-api.ts";
import { Folders } from "../server/streams.ts";
import { mountFiles } from "../server/file-stream.ts";
import { sqliteHost } from "../server/storage.ts";

export const writerToken = "protocol-test-token";

export const protocolHost = (options: { failStorage?: () => boolean; filename?: string } = {}) => {
  // Blobs stay in memory, also beside a database file.
  const storage = sqliteHost(options.filename ?? ":memory:", memoryBlobs);

  // Fail each folder store transaction at its end, so that its writes roll back.
  const faults = Layer.effect(
    StorageOwner,
    Effect.map(StorageOwner, (owner) =>
      decorateOwner(owner, {
        withTransaction: (body) =>
          owner.withTransaction(
            Effect.tap(body, () =>
              options.failStorage?.()
                ? Effect.fail(
                    new StorageFault({
                      operation: "test.injected",
                      message: "injected disk failure",
                      isRetryable: true,
                    }),
                  )
                : Effect.void,
            ),
          ),
      }),
    ),
  ).pipe(Layer.provide(storage));

  const web = HttpRouter.toWebHandler(
    Layer.mergeAll(
      ApiLive,
      IndexApiLive,
      Http.mount(Folders, "/streams/folders"),
      mountFiles(),
    ).pipe(
      Layer.provide(FileIndexLive),
      Layer.provide(IndexLive),
      Layer.provide(Initialise),
      Layer.provide(FolderStoreLive.pipe(Layer.provide(faults))),
      HttpRouter.provideRequest(storage),
      Layer.provide([storage, BunHttpServer.layerHttpServices]),
      Layer.provide(
        ConfigProvider.layer(ConfigProvider.fromUnknown({ FOLDER_SYNC_WRITER_TOKEN: writerToken })),
      ),
    ),
    { disableLogger: true },
  );

  return { fetch: (request: Request) => web.handler(request), stop: () => web.dispose() };
};
