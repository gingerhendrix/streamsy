import { Layer, Schema } from "effect";
import type { HttpClient } from "effect/http";
import { MemoryStorage, type StorageFault, Streamsy, type TransportFault } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { RemoteStreams } from "@streamsy/http";
import { BunStorage } from "@streamsy/storage/bun";

class Notes extends Streamsy.json<Notes>()("StorageHost/Notes", "notes", {
  schema: Schema.String,
}) {}

const group = Streamsy.group(Notes);

type Assignability<To> = <From>(value: From) => From extends To ? 1 : 2;

type Equal<A, B> = Assignability<A> extends Assignability<B> ? true : false;

const services: Equal<Streamsy.Host<typeof group>, Notes | Streamsy.Owned<Notes>> = true;

/** One annotation covers a memory host and a SQLite host for the same group. */
const host = (
  filename: string,
  options: MemoryStorage.Options = {},
): Layer.Layer<Streamsy.Host<typeof group>, StorageFault> =>
  filename === ":memory:"
    ? MemoryStorage.layer(group, options)
    : BunStorage.layer(group, { client: { filename } });

const bunOptions: BunStorage.Options = { client: { filename: ":memory:" }, longPollTimeoutMs: 100 };

// @ts-expect-error BunStorage.Options requires a client.
const missingClient: BunStorage.Options = {};

/** A remote layer provides the same stream services, without the `Owned` markers. */
const remote: Layer.Layer<
  Streamsy.Services<typeof group>,
  TransportFault,
  HttpClient.HttpClient
> = RemoteStreams.layer(group, { baseUrl: "http://localhost" });

// @ts-expect-error A remote layer gives no Owned<Notes>: its streams are on another owner.
const remoteHost: Layer.Layer<
  Streamsy.Host<typeof group>,
  TransportFault,
  HttpClient.HttpClient
> = RemoteStreams.layer(group, { baseUrl: "http://localhost" });

/** Streams bound over a shared local protocol have their `Owned` markers. */
const sharedHost: Layer.Layer<Streamsy.Host<typeof group>, StorageFault> = Protocol.bindOwned(
  BunStorage.layerProtocol(bunOptions),
  group,
);

const remoteProtocol = RemoteStreams.layerProtocol({ baseUrl: "http://localhost" });

// @ts-expect-error A remote protocol gives no StorageOwner, so bindOwned rejects it.
const remoteOwned = Protocol.bindOwned(remoteProtocol, group);

void [services, host, bunOptions, missingClient, remote, remoteHost, sharedHost, remoteOwned];
