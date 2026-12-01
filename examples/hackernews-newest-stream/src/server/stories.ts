import { Streamsy, type DurableState } from "@streamsy/core";
import { HackerNewsStory } from "../state-schema.ts";

export class HackerNewsStories extends Streamsy.state<HackerNewsStories>()(
  "HackerNews/Stories",
  "hackernews/newest",
  { params: {}, collections: { "hn-story": { schema: HackerNewsStory, key: "id" } } },
) {}

export const storiesAddress = HackerNewsStories.at({});

export type StoryChange = DurableState.Change<typeof storiesAddress.collections>;

/** One item of the stories stream: a story change or a State control. */
export type StoryEvent = DurableState.CollectionsEvent<typeof storiesAddress.collections>;
