// Where a `follow` is, and when a stream connects again. No I/O.
import { describe, expect, test } from "vitest";
import { DEFAULTS, type Options, type Page, streamRequest } from "../../src/core.js";
import {
  BadRequest,
  NotReady,
  StorageFailed,
  TransportError,
  UnexpectedResponse,
} from "../../src/errors.js";
import { FollowState, Reconnects, resumeAfter } from "../../src/follow.js";
import type { Output } from "../../src/models.js";

const OPTIONS: Options = { ...DEFAULTS, baseUrl: "http://gateway" };
const REQUEST = streamRequest("t", "a", undefined, OPTIONS);

const output = (seq: number): Output => ({
  agent_id: "a",
  codec: "json",
  partition: 0,
  offset: seq,
  seq,
});
const page = (seqs: number[], next: string, more: boolean): Page<Output> => ({
  items: seqs.map(output),
  next,
  more,
});
const seqs = (outputs: Output[]): number[] => outputs.map((o) => o.seq);
const at = (state: FollowState): unknown[] => [state.paging, state.cursor, state.lastEventId];

describe("FollowState", () => {
  test("drops repeats and keeps order", () => {
    const state = new FollowState("start");
    expect(at(state)).toEqual([true, "start", 0]);

    expect(seqs(state.paged(page([3, 5], "c1", true)))).toEqual([3, 5]);
    expect(at(state)).toEqual([true, "c1", 5]);
    expect(seqs(state.paged(page([5, 8], "c2", false)))).toEqual([8]);
    expect(at(state)).toEqual([false, "c2", 8]);

    // Live: what was paged already is dropped.
    expect([5, 8, 9, 9, 4, 12].map((seq) => state.take(output(seq)))).toEqual([
      false,
      false,
      true,
      false,
      false,
      true,
    ]);

    // A gap: page again from the cursor.
    state.gap();
    expect(at(state)).toEqual([true, "c2", 12]);
  });

  test("with no cursor and an output of seq 0", () => {
    const state = new FollowState(undefined);
    expect(at(state)).toEqual([true, undefined, 0]);
    expect(state.take(output(0))).toBe(true);
    expect(state.take(output(0))).toBe(false);
  });
});

test("resumeAfter asks from 0 once a stream was open and nothing was seen", () => {
  expect(resumeAfter(undefined, false)).toBeUndefined();
  expect(resumeAfter(undefined, true)).toBe(0);
  expect(resumeAfter(7, false)).toBe(7);
  expect(resumeAfter(7, true)).toBe(7);
  expect(resumeAfter(0, false)).toBe(0);
});

describe("Reconnects", () => {
  const lost = () => new TransportError(new TypeError(), { maybeStored: false });

  test("backs off from 100 ms, doubling to 5 s, without a limit by default", () => {
    const reconnects = new Reconnects(undefined, () => 1);
    const delays = Array.from({ length: 2000 }, () => reconnects.nextDelayMs(REQUEST, lost()));
    expect(delays.slice(0, 8)).toEqual([100, 200, 400, 800, 1600, 3200, 5000, 5000]);
    expect(delays.at(-1)).toBe(5000);
  });

  test("gives up after maxReconnects, and counts again after something arrived", () => {
    const reconnects = new Reconnects(2, () => 1);
    const next = () => reconnects.nextDelayMs(REQUEST, lost());
    expect([next(), next(), next()]).toEqual([100, 200, undefined]);
    reconnects.received();
    expect([next(), next(), next()]).toEqual([100, 200, undefined]);
    expect(new Reconnects(0).nextDelayMs(REQUEST, lost())).toBeUndefined();
  });

  test("honours Retry-After up to 30 s", () => {
    const failure = new NotReady(503, "not_ready", "m", { retryAfterMs: 60_000 });
    expect(new Reconnects(undefined).nextDelayMs(REQUEST, failure)).toBe(30_000);
  });

  test.each([
    new StorageFailed(500, "storage_error", "m"),
    new BadRequest(400, "bad_request", "m"),
    new UnexpectedResponse(200),
    new UnexpectedResponse(500),
    new UnexpectedResponse(302),
  ])("does not connect again after %o", (failure) => {
    expect(new Reconnects(undefined).nextDelayMs(REQUEST, failure)).toBeUndefined();
  });

  test.each([502, 503, 504])("connects again after a proxy's %s", (status) => {
    const failure = new UnexpectedResponse(status);
    expect(new Reconnects(undefined, () => 1).nextDelayMs(REQUEST, failure)).toBe(100);
  });
});
