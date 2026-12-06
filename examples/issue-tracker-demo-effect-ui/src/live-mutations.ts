import { Frontier } from "@streamsy/core";
import { Comment, Issue, Project } from "@streamsy/issue-tracker-demo-contract/state-schema";
import type {
  CommentInput,
  IssueInput,
  ProjectInput,
} from "@streamsy/issue-tracker-demo-contract/api-schema";
import { Live } from "@streamsy/sync/effect-ui";
import { Effect, Schema, Struct } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { IssuePatch } from "./domain/workspace.ts";
import { Workspaces } from "./workspace-views.ts";

export class WriteRefused extends Schema.TaggedError<
  WriteRefused,
  { readonly brand: unique symbol }
>()("IssueTrackerWriteRefused", { message: Schema.String }) {}

const ErrorBody = Schema.Struct({ error: Schema.String });

const Written = Schema.Struct({ token: Frontier.Token });

/** The API treats `txid` as an idempotency key, so a transient HTTP error is worth a retry. */
const retry = { while: HttpClient.isTransientError };

const apiUrl = (workspaceId: string, path: string) =>
  `/api/w/${encodeURIComponent(workspaceId)}${path}`;

const send = (client: HttpClient.HttpClient, request: HttpClientRequest.HttpClientRequest) =>
  Effect.gen(function* () {
    const response = yield* client.execute(request);

    if (response.status >= 400 && response.status < 500 && response.status !== 429) {
      const message = yield* HttpClientResponse.schemaBodyJson(ErrorBody)(response).pipe(
        Effect.map(({ error }) => error),
        Effect.orElseSucceed(() => `Request failed with status ${response.status}`),
      );

      return yield* new WriteRefused({ message });
    }

    const ok = yield* HttpClientResponse.filterStatusOk(response);
    const { token } = yield* HttpClientResponse.schemaBodyJson(Written)(ok);

    return token;
  });

export class CreateProject extends Live.Mutation<CreateProject>()("issues/CreateProject", {
  args: { ...Workspaces.paramCodecs, project: Project },
  error: WriteRefused,
  retry,
  optimistic: (tx, { workspaceId, project }) =>
    tx.at(Workspaces, { workspaceId }).project.upsert(project),
}) {
  static readonly layer = this.toLayer(
    Effect.map(
      HttpClient.HttpClient,
      (client) =>
        ({ workspaceId, project }, { txid }) =>
          send(
            client,
            HttpClientRequest.post(apiUrl(workspaceId, "/projects")).pipe(
              HttpClientRequest.bodyJsonUnsafe({
                id: project.id,
                name: project.name,
                description: project.description,
                txid,
              } satisfies ProjectInput),
            ),
          ),
    ),
  );
}

export class CreateIssue extends Live.Mutation<CreateIssue>()("issues/CreateIssue", {
  args: { ...Workspaces.paramCodecs, issue: Issue },
  error: WriteRefused,
  retry,
  optimistic: (tx, { workspaceId, issue }) => {
    const workspace = tx.at(Workspaces, { workspaceId });

    if (workspace.project.get(issue.projectId) !== undefined) workspace.issue.upsert(issue);
  },
}) {
  static readonly layer = this.toLayer(
    Effect.map(
      HttpClient.HttpClient,
      (client) =>
        ({ workspaceId, issue }, { txid }) =>
          send(
            client,
            HttpClientRequest.post(apiUrl(workspaceId, "/issues")).pipe(
              HttpClientRequest.bodyJsonUnsafe({
                id: issue.id,
                projectId: issue.projectId,
                title: issue.title,
                status: issue.status,
                updatedBy: issue.updatedBy,
                txid,
              } satisfies IssueInput),
            ),
          ),
    ),
  );
}

export class UpdateIssue extends Live.Mutation<UpdateIssue>()("issues/UpdateIssue", {
  args: {
    ...Workspaces.paramCodecs,
    issueId: Schema.String,
    patch: IssuePatch,
    updatedAt: Schema.String,
    updatedBy: Schema.optionalKey(Schema.String),
  },
  error: WriteRefused,
  retry,
  optimistic: (tx, { workspaceId, issueId, patch, updatedAt, updatedBy }) => {
    const issues = tx.at(Workspaces, { workspaceId }).issue;
    const prior = issues.get(issueId);

    if (prior === undefined) return;
    const issue = { ...Struct.omit(prior, ["updatedBy"]), ...patch, updatedAt };

    issues.upsert(updatedBy === undefined ? issue : { ...issue, updatedBy });
  },
}) {
  static readonly layer = this.toLayer(
    Effect.map(
      HttpClient.HttpClient,
      (client) =>
        ({ workspaceId, issueId, patch, updatedBy }, { txid }) =>
          send(
            client,
            HttpClientRequest.patch(
              apiUrl(workspaceId, `/issues/${encodeURIComponent(issueId)}`),
            ).pipe(
              HttpClientRequest.bodyJsonUnsafe({ ...patch, updatedBy, txid } satisfies IssueInput),
            ),
          ),
    ),
  );
}

export class CreateComment extends Live.Mutation<CreateComment>()("issues/CreateComment", {
  args: { ...Workspaces.paramCodecs, comment: Comment },
  error: WriteRefused,
  retry,
  optimistic: (tx, { workspaceId, comment }) => {
    const workspace = tx.at(Workspaces, { workspaceId });

    if (workspace.issue.get(comment.issueId) !== undefined) workspace.comment.upsert(comment);
  },
}) {
  static readonly layer = this.toLayer(
    Effect.map(
      HttpClient.HttpClient,
      (client) =>
        ({ workspaceId, comment }, { txid }) =>
          send(
            client,
            HttpClientRequest.post(apiUrl(workspaceId, "/comments")).pipe(
              HttpClientRequest.bodyJsonUnsafe({
                id: comment.id,
                issueId: comment.issueId,
                author: comment.author,
                body: comment.body,
                txid,
              } satisfies CommentInput),
            ),
          ),
    ),
  );
}
