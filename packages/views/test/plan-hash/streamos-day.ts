// The plan shape of the StreamOS day circuit
// (streamos apps/streams-server/src/day/circuit.ts): joins on View.key(...) composite equality,
// a closure with a part, View.field(..., "path"), concat, top with View.key.asc(), chained left
// joins, a grouped aggregate, View.routed with and without a row, and View.fn calls that take
// whole rows. Schemas keep only the fields the views read, so the hash is not StreamOS's own.
import { Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { Schema } from "effect";
import { View, type TypedExpression } from "../../src/index.ts";

const RowIdentity = {
  key: Schema.String,
  workspace: Schema.String,
  date: Schema.String,
  streamId: Schema.String,
};

const StreamValue = Schema.Struct({
  streamId: Schema.String,
  workspace: Schema.String,
  date: Schema.String,
  updatedAt: Schema.String,
});

const MembershipValue = Schema.Struct({
  streamId: Schema.String,
  date: Schema.String,
  type: Schema.String,
  id: Schema.String,
  index: Schema.Finite,
  via: Schema.optional(Schema.Literals(["log", "legacy-file"])),
});

const TaskValue = Schema.Struct({ ...RowIdentity, kind: Schema.String, title: Schema.String });

const ScratchFolderValue = Schema.Struct({ ...RowIdentity, path: Schema.String });

const ArtifactMarkValue = Schema.Struct({ changeBoundary: Schema.String });

const ArtifactMark = Schema.Struct({
  ...RowIdentity,
  relativePath: Schema.String,
  value: ArtifactMarkValue,
});

const FileHead = Schema.Struct({
  ...RowIdentity,
  relativePath: Schema.String,
  name: Schema.String,
  updatedAt: Schema.String,
});

const AgentRow = Schema.Struct({
  key: Schema.String,
  type: Schema.String,
  id: Schema.String,
  updatedAt: Schema.String,
  createdAt: Schema.optional(Schema.String),
  day: Schema.optional(Schema.String),
  parentRef: Schema.optional(Schema.String),
});

const StatusRow = Schema.Struct({ key: Schema.String, derivedStatus: Schema.String });

const StaleRow = Schema.Struct({ key: Schema.String, staleAt: Schema.String });

class Agents extends Streamsy.state<Agents>()("PlanHash/Agents", "plan-hash/agents", {
  params: {},
  collections: {
    agent: { schema: AgentRow, key: "key" },
    status: { schema: StatusRow, key: "key" },
    stale: { schema: StaleRow, key: "key" },
  },
}) {}

class StreamFiles extends Streamsy.state<StreamFiles>()("PlanHash/Files", "plan-hash/files", {
  params: {},
  collections: { file: { schema: FileHead, key: "key" } },
}) {}

class Streams extends Streamsy.state<Streams>()("PlanHash/Streams", "plan-hash/streams", {
  params: {},
  collections: {
    stream: { schema: Schema.Struct({ ...RowIdentity, value: StreamValue }), key: "key" },
    membership: { schema: Schema.Struct({ ...RowIdentity, value: MembershipValue }), key: "key" },
    task: { schema: Schema.Struct({ ...RowIdentity, value: TaskValue }), key: "key" },
    scratchFolder: {
      schema: Schema.Struct({ ...RowIdentity, value: ScratchFolderValue }),
      key: "key",
    },
    artifactMark: { schema: ArtifactMark, key: "key" },
  },
}) {}

const DayRow = Schema.Struct({
  key: Schema.String,
  workspace: Schema.String,
  date: Schema.String,
  streamIds: Schema.Array(Schema.String),
  streamCount: Schema.Finite,
  updatedAt: Schema.String,
});

const ArtifactRow = Schema.Struct({ ...RowIdentity, relativePath: Schema.String });

const ParticipantRow = Schema.Struct({
  key: Schema.String,
  streamId: Schema.String,
  date: Schema.String,
  depth: Schema.Finite,
});

class DayRows extends Streamsy.state<DayRows>()(
  "PlanHash/DayRows",
  "plan-hash/:workspace/day/:date/g/:generation",
  {
    params: { workspace: Schema.String, date: Schema.String, generation: Schema.FiniteFromString },
    collections: {
      stream: { schema: StreamValue, key: "streamId" },
      task: { schema: TaskValue, key: "key" },
      scratchFolder: { schema: ScratchFolderValue, key: "key" },
      day: { schema: DayRow, key: "date" },
      participant: { schema: ParticipantRow, key: "key" },
      artifact: { schema: ArtifactRow, key: "key" },
    },
  },
) {}

const dayKey = View.fn(
  "day-key",
  1,
  (workspace: string, date: string) => `${workspace}/days/${date}`,
);

const agentRef = View.fn("agent-ref", 1, (type: string, id: string): string => `${type}:${id}`);

type Membership = typeof MembershipValue.Type;

type ParticipantCandidate = {
  readonly member: Membership;
  readonly ref: string;
  readonly depth: number;
  readonly path?: readonly string[];
};

const lineageParent = View.fn(
  "lineage-parent",
  1,
  (day: string | undefined, parentRef: string | undefined, ref: string) =>
    day && parentRef && parentRef !== ref ? parentRef : undefined,
);

const lineagePart = View.fn(
  "lineage-part",
  1,
  (createdAt: string | undefined, updatedAt: string, ref: string) =>
    `${createdAt ?? updatedAt}\u0001${ref}`,
);

const buildParticipant = View.fn(
  "participant-row",
  2,
  (
    { member, ref, depth }: ParticipantCandidate,
    date: string,
    _agent: typeof AgentRow.Type | undefined,
    _status: typeof StatusRow.Type | undefined,
    _stale: typeof StaleRow.Type | undefined,
  ) => ({ key: `${member.streamId}/${ref}`, streamId: member.streamId, date, depth }),
);

type DayScope = Pick<TypedExpression<typeof StreamValue.Type>, "workspace" | "date">;

type StreamScope = DayScope & Pick<TypedExpression<typeof StreamValue.Type>, "streamId">;

const byDay = ({ workspace, date }: DayScope) => ({ workspace, date });

const streamIdentity = ({ workspace, date, streamId }: StreamScope) =>
  View.key(workspace, date, streamId);

const sameStream = (row: StreamScope, stream: StreamScope) =>
  streamIdentity(row).eq(streamIdentity(stream));

const streams = View.from(Streams, "stream");

const includeArtifact = View.fn("is-artifact-path", 1, (path: string) => path.endsWith(".md"));

const artifactLookupPath = View.fn("artifact-lookup-path", 1, (path: string) => path);

const buildArtifact = View.fn(
  "artifact-row",
  1,
  ({ mark: _mark, ...file }: typeof FileHead.Type & { mark?: typeof ArtifactMark.Type }) => ({
    key: file.key,
    workspace: file.workspace,
    date: file.date,
    streamId: file.streamId,
    relativePath: file.relativePath,
  }),
);

const artifacts = View.from(StreamFiles, "file")
  .where(({ relativePath }) => includeArtifact(relativePath))
  .leftJoin(View.from(Streams, "artifactMark"), {
    as: "mark",
    on: (file, mark) =>
      View.key(file.workspace, file.streamId, artifactLookupPath(file.relativePath)).eq(
        View.key(mark.workspace, mark.streamId, mark.relativePath),
      ),
  });

const tasks = View.from(Streams, "task").join(streams, { as: "stream", on: sameStream });

const scratchFolders = View.from(Streams, "scratchFolder").join(streams, {
  as: "stream",
  on: sameStream,
});

const members = View.from(Streams, "membership")
  .join(streams, { as: "stream", on: sameStream })
  .select(({ stream, value }) => ({
    ...byDay(stream),
    member: value,
    ref: agentRef(value.type, value.id),
  }));

const agents = View.from(Agents, "agent");

const lineage = agents.closure({
  parent: (row) => lineageParent(row.day, row.parentRef, row.key),
  part: (row) => lineagePart(row.createdAt, row.updatedAt, row.key),
  maxDepth: 64,
});

const direct = members.select((row) => ({
  ...byDay(row),
  member: row.member,
  ref: row.ref,
  depth: View.literal(0),
}));

const inherited = members
  .join(lineage, { as: "lineage", on: (member, row) => member.ref.eq(row.ancestor) })
  .select((row) => ({
    ...byDay(row),
    member: row.member,
    ref: row.lineage.node,
    depth: row.lineage.depth,
    path: View.field(row.lineage, "path"),
  }));

const nearest = direct.concat(inherited).top({
  partitionBy: (row) => [row.workspace, row.date, row.member.streamId, row.ref],
  by: (row) => [row.depth.asc(), View.key.asc()],
  limit: 1,
});

const participants = nearest
  .leftJoin(agents, { as: "agent", on: (member, agent) => member.ref.eq(agent.key) })
  .leftJoin(View.from(Agents, "status"), {
    as: "status",
    on: (member, status) => member.ref.eq(status.key),
  })
  .leftJoin(View.from(Agents, "stale"), {
    as: "stale",
    on: (member, stale) => member.ref.eq(stale.key),
  });

const day = streams
  .groupBy(byDay)
  .aggregate((row) => ({
    streamIds: View.list(row.streamId),
    streamCount: View.count(),
    updatedAt: View.max(row.value.updatedAt),
  }))
  .select((row) => ({
    key: dayKey(row.workspace, row.date),
    ...byDay(row),
    streamIds: row.streamIds,
    streamCount: row.streamCount,
    updatedAt: row.updatedAt,
  }));

export const dayCircuit = View.circuit({
  id: "plan-hash-day-rows",
  generation: 1,
  params: {},
  output: Projection.perGeneration(DayRows, "generation", { routeBy: ["workspace", "date"] }),
  views: {
    stream: View.routed(streams, { by: byDay, row: ({ value }) => value }),
    task: View.routed(tasks, { by: ({ stream }) => byDay(stream), row: ({ value }) => value }),
    scratchFolder: View.routed(scratchFolders, {
      by: ({ stream }) => byDay(stream),
      row: ({ value }) => value,
    }),
    day: View.routed(day, { by: byDay }),
    artifact: View.routed(artifacts, { by: byDay, row: (row) => buildArtifact(row) }),
    participant: View.routed(participants, {
      by: byDay,
      row: (row) => buildParticipant(row, row.date, row.agent, row.status, row.stale),
    }),
  },
});
