import { expect, it } from "vitest";
import { Option, Record, Schema } from "effect";
import { StreamId } from "../../src/schema/index.ts";
import * as StreamAddress from "../../src/toolkit/address.ts";
import * as StreamRoute from "../../src/toolkit/route.ts";

const Entry = Schema.Struct({ text: Schema.String });

it("a template route parses and builds the same id", () => {
  const journal = StreamRoute.json("journal/:user", {
    params: { user: Schema.String },
    schema: Entry,
  });

  expect(journal.template).toBe("journal/:user");
  const address = journal.address({ user: "ann" });
  expect(address.id).toBe(StreamId.make("journal/ann"));
  expect(address.contentType).toBe("application/json");
  expect(Option.getOrUndefined(journal.parse("journal/ann"))).toEqual({ user: "ann" });

  for (const id of ["journal/ann", "journal", "journal/ann/notes", "drafts/ann", "journal/"])
    expect(journal.match(id)).toBe(id === "journal/ann");
});

it("multi-segment templates keep parameter identity", () => {
  const log = StreamRoute.json("fold/sessions/:session/events", {
    params: { session: Schema.String },
    schema: Entry,
  });

  expect(Option.getOrUndefined(log.parse("fold/sessions/s1/events"))).toEqual({ session: "s1" });
  expect(log.address({ session: "s1" }).id).toBe(StreamId.make("fold/sessions/s1/events"));

  const two = StreamRoute.json("fold/sessions/:session/:kind", {
    params: { session: Schema.String, kind: Schema.String },
    schema: Entry,
  });

  expect(Option.getOrUndefined(two.parse("fold/sessions/s1/events"))).toEqual({
    session: "s1",
    kind: "events",
  });
});

it("a parameter that fails its codec is not a match", () => {
  const order = StreamRoute.json("orders/:orderId", {
    params: { orderId: Schema.FiniteFromString.pipe(Schema.check(Schema.isGreaterThan(0))) },
    schema: Entry,
  });

  expect(Option.getOrUndefined(order.parse("orders/7"))).toEqual({ orderId: 7 });
  expect(Option.isNone(order.parse("orders/0"))).toBe(true);
  expect(Option.isNone(order.parse("orders/seven"))).toBe(true);
  expect(order.match("orders/seven")).toBe(false);
  expect(order.address({ orderId: 7 }).id).toBe(StreamId.make("orders/7"));
});

it("a built parameter must be a canonical id segment", () => {
  const upload = StreamRoute.bytes("uploads/:name", { params: { name: Schema.String } });
  expect(upload.address({ name: "a.png" }).id).toBe(StreamId.make("uploads/a.png"));

  for (const name of ["", ".", "..", "a/b", "a%2Fb", "a?b", "a#b", "a\\b"])
    expect(() => upload.address({ name })).toThrow(RangeError);
});

it("bytes sets the content type and defaults to octet-stream", () => {
  const upload = StreamRoute.bytes("uploads/:name", {
    params: { name: Schema.String },
    contentType: "image/png",
  });

  expect(upload.address({ name: "a.png" }).contentType).toBe("image/png");
  expect(upload.address({ name: "a.png" })._tag).toBe("Bytes");
  const plain = StreamRoute.bytes("blobs/:name", { params: { name: Schema.String } });
  expect(plain.address({ name: "a" }).contentType).toBe("application/octet-stream");
});

it("a custom route wraps a grammar a template cannot express", () => {
  const sessionLog = StreamRoute.custom({
    parse: (id) => {
      const match = /^fold\/sessions\/(.+)\/events$/.exec(id);

      return match?.[1] === undefined ? Option.none() : Option.some({ session: match[1] });
    },
    address: ({ session }) =>
      StreamAddress.json(`fold/sessions/${session}/events`, { schema: Entry }),
  });

  expect(sessionLog.template).toBe("");
  expect(Option.getOrUndefined(sessionLog.parse("fold/sessions/s1/events"))).toEqual({
    session: "s1",
  });
  expect(sessionLog.match("fold/sessions/s1/events")).toBe(true);
  expect(sessionLog.match("fold/sessions/s1")).toBe(false);
  expect(sessionLog.address({ session: "s1" }).id).toBe(StreamId.make("fold/sessions/s1/events"));
});

it("the template constructor rejects a malformed grammar", () => {
  for (const template of ["", "/journal/:user", "journal//:user", "journal/:", "journal/:a:1"])
    expect(() =>
      // @ts-expect-error a widened template is a compile error; this checks the runtime grammar
      StreamRoute.json(template, {
        params: { user: Schema.String, "a:1": Schema.String },
        schema: Entry,
      }),
    ).toThrow();
  expect(() =>
    StreamRoute.json("journal/:a/:a", { params: { a: Schema.String }, schema: Entry }),
  ).toThrow(RangeError);
});

it("the codec record backstop covers a widened template", () => {
  // A widened string is a compile error, but a cast or a JavaScript caller still
  // reaches the constructor, so the runtime backstop must catch a mismatch.
  const widenedTemplate: string = "journal/:user";
  expect(() =>
    // @ts-expect-error a widened template is a compile error
    StreamRoute.json(widenedTemplate, { params: { user: Schema.String }, schema: Entry }),
  ).not.toThrow();
  expect(() =>
    // @ts-expect-error a widened template is a compile error
    StreamRoute.json(widenedTemplate, {
      params: { user: Schema.String, extra: Schema.String },
      schema: Entry,
    }),
  ).toThrow(RangeError);
  // @ts-expect-error a widened template is a compile error
  expect(() => StreamRoute.json(widenedTemplate, { params: {}, schema: Entry })).toThrow(
    RangeError,
  );
});

it("a template hole whose value adds a parameter throws at definition", () => {
  // The literal parts name no parameter, so the type accepts the declaration
  // without codecs. The runtime check sees the `:name` in the value.
  const segment: string = ":user";
  expect(() => StreamRoute.json(`journal/${segment}`, { schema: Entry })).toThrow(RangeError);
  expect(() => StreamRoute.json(`journal/${segment}`, { params: {}, schema: Entry })).toThrow(
    RangeError,
  );
  const generation: number = 3;
  expect(StreamRoute.json(`results/g/${generation}`, { schema: Entry }).template).toBe(
    "results/g/3",
  );
});

it("state routes round trip decoded params and reject bad segments", () => {
  const params = { id: Schema.FiniteFromString };

  const route = StreamRoute.state("catalog/:id", {
    params,
    collections: { entry: { schema: Entry, key: "text" } },
  });

  expect(route.paramCodecs).toBe(params);
  const address = route.address({ id: 7 });
  expect(Record.keys(address.collections)).toEqual(["entry"]);
  expect(route.parse(address.id)).toEqual(Option.some({ id: 7 }));
  expect(address.contentType).toBe("application/json");

  for (const id of ["catalog/no", "catalog/..", "catalog/7/extra"])
    expect(route.parse(id)).toEqual(Option.none());
});
