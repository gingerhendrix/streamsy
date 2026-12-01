import type { StorageFault, StorageOwner, Streamsy } from "@streamsy/core";
import type { Protocol } from "@streamsy/core/protocol";
import { SqliteClient } from "@effect/sql-sqlite-do";
import { Layer } from "effect";
import type { SqlClient } from "effect/sql";
import { sharedSqlClientLayer } from "./boundary.ts";
import {
  hostOver,
  layerWithDurableObjectTransactions,
  ownedClient,
  protocolOver,
  type SqlStorageOptions,
} from "./storage.ts";

interface DurableObjectStorageOptions extends SqlStorageOptions {
  /** Full DurableObjectStorage is required because Storage mutations are transactional. */
  readonly client: Parameters<typeof SqliteClient.make>[0] & {
    readonly storage: NonNullable<Parameters<typeof SqliteClient.make>[0]["storage"]>;
  };
}

export const DEFAULT_LONG_POLL_TIMEOUT_MS = 25_000;

/** Options for `layer` and `layerProtocol`. */
export interface Options extends DurableObjectStorageOptions, Protocol.ProtocolOptions {}

/**
 * Official Durable Object SQLite owner and its client. Each build is a new owner with
 * its own id. The id does not come from the driver's shared transaction service.
 */
const storageLayer = (options: DurableObjectStorageOptions) =>
  ownedClient(
    layerWithDurableObjectTransactions(options),
    Layer.effectContext(sharedSqlClientLayer(SqliteClient.make(options.client))),
  );

const protocolOptions = (options: Options): Protocol.ProtocolOptions => ({
  ...options,
  longPollTimeoutMs: options.longPollTimeoutMs ?? DEFAULT_LONG_POLL_TIMEOUT_MS,
});

/** Protocol over the official Durable Object SQLite layer. */
export const layerProtocol = (options: Options) =>
  protocolOver(storageLayer(options), protocolOptions(options));

/** Durable Object SQLite host for a group: its streams, the owner and the client. */
export const layer = <const Keys extends ReadonlyArray<Streamsy.Any>>(
  group: Streamsy.Group<Keys>,
  options: Options,
): Layer.Layer<
  Streamsy.Host<Streamsy.Group<Keys>> | StorageOwner | SqlClient.SqlClient,
  StorageFault
> => hostOver(storageLayer(options), protocolOptions(options), group);
