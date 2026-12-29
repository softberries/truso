// The server-sent-event parser.
import { describe, expect, test } from "vitest";
import { type SseEvent, SseParser } from "../../src/sse.js";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);

const STREAM = bytes(
  ": hello\n\n" +
    'event: output\nid: 7\ndata: {"seq": 7, "payload": "zażółć"}\n\n' +
    "event: gap\r\ndata: {}\r\n\r\n" +
    "data: a\rdata: b\r\r",
);
const EVENTS: SseEvent[] = [
  { event: "output", data: '{"seq": 7, "payload": "zażółć"}', id: "7" },
  { event: "gap", data: "{}", id: undefined },
  { event: "message", data: "a\nb", id: undefined },
];

function parse(...chunks: (Uint8Array | string)[]): SseEvent[] {
  const parser = new SseParser();
  return chunks.flatMap((chunk) => parser.feed(typeof chunk === "string" ? bytes(chunk) : chunk));
}

describe("SseParser", () => {
  test("an event split at every byte", () => {
    expect(parse(STREAM)).toEqual(EVENTS);
    for (let at = 0; at <= STREAM.length; at += 1) {
      expect(parse(STREAM.subarray(0, at), STREAM.subarray(at)), `at ${at}`).toEqual(EVENTS);
    }
    expect(parse(...Array.from(STREAM, (byte) => new Uint8Array([byte])))).toEqual(EVENTS);
  });

  test("a UTF-8 character split across chunks", () => {
    const encoded = bytes("data: \u{1f600}\n\n");
    for (const at of [7, 8, 9]) {
      expect(parse(encoded.subarray(0, at), encoded.subarray(at))).toEqual([
        { event: "message", data: "\u{1f600}", id: undefined },
      ]);
    }
  });

  test("CRLF split across chunks", () => {
    // Were the `\n` read as a line of its own, it would end the event early.
    expect(parse("data: a\r", "\ndata: b\r", "", "\n\r", "\n")).toEqual([
      { event: "message", data: "a\nb", id: undefined },
    ]);
  });

  test("a comment-only chunk yields nothing", () => {
    expect(parse(":\n\n", ": keep-alive\r\n\r\n")).toEqual([]);
  });

  test("multi-line data", () => {
    expect(parse("data: one\ndata:two\ndata:\ndata:  three\n\n")).toEqual([
      { event: "message", data: "one\ntwo\n\n three", id: undefined },
    ]);
  });

  test("an event without id keeps no id", () => {
    expect(parse("id: 1\ndata: a\n\ndata: b\n\n").map((event) => event.id)).toEqual([
      "1",
      undefined,
    ]);
  });

  test("a field without a colon", () => {
    expect(parse("event\ndata\nid\nunknown\n\n")).toEqual([{ event: "message", data: "", id: "" }]);
  });

  test("an event without data is not one and leaves nothing behind", () => {
    expect(parse("event: gap\n\ndata: x\n\n")).toEqual([
      { event: "message", data: "x", id: undefined },
    ]);
  });

  test("a byte order mark is skipped", () => {
    expect(parse(new Uint8Array([0xef, 0xbb]), new Uint8Array([0xbf]), "data: x\n\n")).toEqual([
      { event: "message", data: "x", id: undefined },
    ]);
  });
});
