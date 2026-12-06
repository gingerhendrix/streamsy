import { expect, it } from "@effect/vitest";
import { Array, Effect, Exit, Option } from "effect";
import { HttpClientRequest, HttpClientResponse } from "effect/http";
import { Socket } from "effect/socket";
import { StreamId, type ReadNextResult } from "@streamsy/core";
import * as Response from "../../src/remote/response.ts";
import { frameDecoder, socketEnd } from "../../src/remote/socket-frames.ts";

const id = StreamId.make("notes");

const encoder = new TextEncoder();

const open = (contentType: string, protocol = "streamsy-live.v1") =>
  JSON.stringify({ type: "open", protocol, contentType, streamNextOffset: "0000_0000" });

interface ControlFields {
  readonly streamNextOffset: string;
  readonly streamCursor?: string;
  readonly upToDate?: boolean;
  readonly streamClosed?: boolean;
}

const control = (fields: ControlFields) => JSON.stringify({ type: "control", ...fields });

/** Pushes frames in order and collects the batches they complete. */
const decodeAll = (frames: ReadonlyArray<string | Uint8Array>) =>
  Effect.gen(function* () {
    const decoder = frameDecoder();
    const batches: Array<ReadNextResult> = [];

    for (const frame of frames) {
      const batch = yield* decoder.push(frame);

      if (Option.isSome(batch)) batches.push(batch.value);
    }

    return batches;
  });

/** The long-poll decoder's result for the same body and headers. */
const longPoll = (contentType: string, body: Uint8Array, offset: string, cursor: string) =>
  Response.readNext(
    "readNext",
    HttpClientResponse.fromWeb(
      HttpClientRequest.get("http://localhost/notes"),
      new globalThis.Response(body, {
        status: 200,
        headers: {
          "content-type": contentType,
          "stream-next-offset": offset,
          "stream-cursor": cursor,
          "stream-up-to-date": "true",
        },
      }),
    ),
    { id },
  );

const bodies = [
  ["application/json", encoder.encode('[{"a":1},{"b":2}]')],
  ["text/plain", encoder.encode("hello")],
  ["application/octet-stream", new Uint8Array([0, 1, 2, 255])],
] as const;

for (const [contentType, body] of bodies)
  it.effect(`2. a data and control pair for ${contentType} equals the long-poll result`, () =>
    Effect.gen(function* () {
      const batches = yield* decodeAll([
        open(contentType),
        body,
        control({ streamNextOffset: "0000_0001", streamCursor: "c1", upToDate: true }),
      ]);

      expect(batches).toEqual([yield* longPoll(contentType, body, "0000_0001", "c1")]);
    }),
  );

it.effect("3. a control without data is a timed-out batch with upToDate as sent", () =>
  Effect.gen(function* () {
    const batches = yield* decodeAll([
      open("application/json"),
      control({ streamNextOffset: "0000_0001", streamCursor: "c1", upToDate: true }),
      control({ streamNextOffset: "0000_0002", streamCursor: "c2" }),
    ]);

    expect(batches).toEqual([
      {
        contentType: "application/json",
        messages: [],
        timedOut: true,
        nextOffset: "0000_0001",
        cursor: "c1",
        upToDate: true,
        closed: false,
      },
      {
        contentType: "application/json",
        messages: [],
        timedOut: true,
        nextOffset: "0000_0002",
        cursor: "c2",
        upToDate: false,
        closed: false,
      },
    ]);
  }),
);

it.effect("4. several batches in one pull decode to one batch each, in order", () =>
  Effect.gen(function* () {
    const batches = yield* decodeAll([
      open("application/json"),
      encoder.encode("[1]"),
      control({ streamNextOffset: "0000_0001", streamCursor: "c1" }),
      encoder.encode("[2]"),
      encoder.encode("[3]"),
      control({ streamNextOffset: "0000_0002", streamCursor: "c2", upToDate: true }),
    ]);

    expect(Array.map(batches, (batch) => batch.nextOffset)).toEqual(["0000_0001", "0000_0002"]);
    expect(Array.map(batches, (batch) => batch.messages.length)).toEqual([1, 2]);
  }),
);

it.effect("5. frames before a close decode, then the close maps to a retryable fault", () =>
  Effect.gen(function* () {
    const batches = yield* decodeAll([
      open("application/json"),
      encoder.encode("[1]"),
      control({ streamNextOffset: "0000_0001", streamCursor: "c1" }),
      encoder.encode("[2]"),
      control({ streamNextOffset: "0000_0002", streamCursor: "c2", upToDate: true }),
    ]);

    expect(batches).toHaveLength(2);

    const end = socketEnd(
      id,
      new Socket.SocketError({ reason: new Socket.SocketCloseError({ code: 1011 }) }),
    );

    expect(end).toMatchObject({ _tag: "TransportFault", reason: "request", isRetryable: true });
  }),
);

it.effect("a closed control is a closed, up-to-date batch, and the 4100 marker is no batch", () =>
  Effect.gen(function* () {
    const batches = yield* decodeAll([
      open("application/json"),
      control({ streamNextOffset: "-1", streamCursor: "c0" }),
      control({ streamNextOffset: "now", streamCursor: "c0" }),
      control({ streamNextOffset: "0000_0003", streamClosed: true }),
    ]);

    expect(batches).toEqual([
      {
        contentType: "application/json",
        messages: [],
        timedOut: true,
        nextOffset: "0000_0003",
        cursor: "",
        upToDate: true,
        closed: true,
      },
    ]);
  }),
);

it.effect("pong frames are ignored", () =>
  Effect.gen(function* () {
    const batches = yield* decodeAll([
      "pong",
      open("text/plain"),
      "pong",
      control({ streamNextOffset: "0000_0001", streamCursor: "c1" }),
    ]);

    expect(batches).toHaveLength(1);
  }),
);

const protocolErrors = [
  ["data before open", [encoder.encode("[1]")]],
  ["control before open", [control({ streamNextOffset: "0000_0001" })]],
  ["a wrong protocol in open", [open("application/json", "streamsy-live.v2")]],
  ["invalid JSON", [open("application/json"), "{not json"]],
  ["an unknown frame type", [open("application/json"), JSON.stringify({ type: "hello" })]],
  ["a second open", [open("application/json"), open("application/json")]],
] as const;

for (const [name, frames] of protocolErrors)
  it.effect(`19. ${name} gives a non-retryable decode fault`, () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(decodeAll(frames));

      expect(Exit.isFailure(exit)).toBe(true);

      if (Exit.isFailure(exit)) {
        const error = exit.cause.reasons[0];
        expect(error).toMatchObject({
          error: { _tag: "TransportFault", reason: "decode", isRetryable: false },
        });
      }
    }),
  );
