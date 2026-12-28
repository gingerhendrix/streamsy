/**
 * The `HttpEffect` shape contract for the public HTTP program.
 *
 * A host types the program against an Alchemy `HttpEffect`, so three facts must
 * hold: the success type is `HttpServerResponse` alone, the error channel is
 * closed, and the requirement set is exactly the request plus the two protocol
 * services. Vitest does not collect this file, so only `tsc` reads it and
 * every assertion below is checked at compile time.
 */
import { Effect } from "effect";
import { HttpServerRequest, HttpServerResponse } from "effect/http";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { app } from "../../src/adapter.ts";

type Actual = ReturnType<typeof app>;

type Success = Effect.Success<Actual>;

type Failure = Effect.Error<Actual>;

type Requirements = Effect.Services<Actual>;

/** Success is narrowed to `HttpServerResponse`; raw Web responses are wrapped by `app`. */
export const response: Success = HttpServerResponse.empty({ status: 200 });

// @ts-expect-error the raw Web response is not part of the success type
export const raw: Success = new Response("x");

// @ts-expect-error the error channel is closed, so no failure type is assignable to it
export const failure: Failure = new Error("closed");

type Contains<Set, Address> = [Address] extends [Set] ? true : false;

type Exactly<Set, All> = [All] extends [Set] ? ([Set] extends [All] ? true : false) : false;

export const requiresRequest: Contains<Requirements, HttpServerRequest.HttpServerRequest> = true;

export const requiresReader: Contains<Requirements, StreamsReader> = true;

export const requiresWriter: Contains<Requirements, StreamsWriter> = true;

export const exact: Exactly<
  Requirements,
  HttpServerRequest.HttpServerRequest | StreamsReader | StreamsWriter
> = true;

// @ts-expect-error the requirement set excludes anything that is not the request or the two services
export const extra: Exactly<Requirements, StreamsReader | StreamsWriter | URL> = true;
