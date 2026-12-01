import { Effect } from "effect";
import { BoardStream, GameEvents, type GameStreams } from "../server/game/streams.ts";
import type { GameEvent } from "../src/domain/events.ts";

/** Import recorded events into the current private command-item format. */
export function appendRecordedEvents(
  streams: GameStreams,
  gameId: string,
  events: readonly GameEvent[],
) {
  return streams.runPromise(
    Effect.gen(function* () {
      const stream = yield* GameEvents;
      const params = { gameId };
      yield* stream.at(params).create();
      const batches: [GameEvent, ...GameEvent[]][] = [];
      for (const event of events) {
        const last = batches.at(-1);
        if (last?.[0].commandId === event.commandId) last.push(event);
        else batches.push([event]);
      }
      for (const batch of batches) yield* stream.at(params).append([{ events: batch }]);
      return (yield* stream.at(params).head()).nextOffset;
    }),
  );
}

export function readBoardRows(streams: GameStreams, gameId: string, generation = "board1") {
  return streams.runPromise(
    Effect.flatMap(BoardStream, (stream) => stream.at({ gameId, generation }).collect()),
  );
}
