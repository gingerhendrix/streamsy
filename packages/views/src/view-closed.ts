import { NonRetryable } from "@streamsy/projection";
import { Schema } from "effect";

/** A call on a local circuit after it, or its host, closed. `id` is the local view's id. */
export class ViewClosed extends Schema.TaggedError<ViewClosed, { readonly brand: unique symbol }>()(
  "ViewClosed",
  {
    id: Schema.String,
  },
) {
  readonly [NonRetryable] = true;

  override get message(): string {
    return `Local Views circuit ${this.id} is closed`;
  }
}
