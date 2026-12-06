import { type HeadResult, Frontier } from "@streamsy/core";
import type { Streams } from "@streamsy/core/protocol";
import type { Input } from "@streamsy/views";
import {
  Array,
  type Cause,
  type Effect,
  type Fiber,
  Option,
  Predicate,
  Record,
  type Stream,
} from "effect";
import type { SyncStreamFault } from "./errors.ts";
import { type KeyChange, type Row, type StateItem, Table } from "./table.ts";

export interface Write extends KeyChange {
  readonly row: Row | undefined;
}

export type Writes = Map<string, Write>;

export interface ReplicaSource {
  readonly state: Input;
  readonly id: string;
  readonly head: Effect.Effect<HeadResult, Streams.HeadFailure>;
  readonly follow: Stream.Stream<Streams.Batch<StateItem>, Streams.FollowFailure>;
}

export class Replica {
  readonly table: Table;
  readonly frontier: string | undefined;
  readonly visible = new Map<string, Write & { readonly row: Row }>();
  readonly seen = new Map<string, number>();
  overlay: Writes = new Map();
  caughtUp = false;
  online = true;
  /** The stream is closed. The table holds its final rows. */
  closed = false;
  /** How the follower ended: a `SyncStreamFault`, or a defect. */
  failure: Cause.Cause<SyncStreamFault> | undefined;
  follower: Fiber.Fiber<void> | undefined;

  constructor(readonly source: ReplicaSource) {
    const { state } = source;
    this.table = new Table(state);
    this.frontier = Option.getOrUndefined(
      Array.findFirst(
        Record.keys(state.collections),
        (name) => state.collections[name]?.schema === Frontier.Row,
      ),
    );
  }

  get id(): string {
    return this.source.id;
  }

  frontierOffset(stream: string): string | undefined {
    if (stream === this.id) return this.table.offset;

    if (this.frontier === undefined) return undefined;

    const offset = this.table.get(this.frontier, stream)?.offset;

    return Predicate.isString(offset) ? offset : undefined;
  }
}
