import { Schema } from "effect";
import { Streamsy, Frontier } from "@streamsy/core";
import { Projection } from "@streamsy/projection";

/** The streams of the workerd object pair. The folder owns `Files`; the user owns `UserFrontier`. */
export class Files extends Streamsy.json<Files>()(
  "FrontierPair/Files",
  "users/:user/folders/:folderId/files",
  {
    params: { user: Schema.String, folderId: Schema.String },
    schema: Schema.String,
  },
) {}

export class UserFrontier extends Frontier.stream<UserFrontier>()(
  "FrontierPair/UserFrontier",
  "users/:user/wake",
  {
    params: { user: Schema.String },
  },
) {}

export const filesFrontier = Projection.frontier({
  id: "files-wake",
  params: { user: Schema.String, folderId: Schema.String },
  input: Files,
  output: UserFrontier,
});
