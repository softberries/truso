// The streams of the client against a scripted `fetch`, and against servers on real sockets.
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { inspect } from "node:util";
import { afterEach, describe, expect, test, vi } from "vitest";
import {
  BadRequest,
  Client,
  type ClientOptions,
  Forbidden,
  GAP,
  type Gap,
  isGap,
  type ItemStream,
  NotFound,
  NotReady,
  type Output,
  StorageFailed,
  TransportError,
  Unauthorized,
  UnexpectedResponse,
} from "../../src/index.js";
import { close, next, pull, take, until, within, sleep } from "../bounded.js";

const TOKEN = "SENTINEL-TOKEN";
const AGENT_ID = "SENTINEL-ID";
const PAYLOAD = "SENTINEL-PAYLOAD";
const TEST_MS = 60_000;

const data = (seq: number) => ({
  agent_type: "t",
  agent_id: AGENT_ID,
  seq,
  partition: 0,
  offset: seq,
  codec: "json",
  payload: PAYLOAD,
});
const output = (seq: number): string =>
  `event: output\nid: ${seq}\ndata: ${JSON.stringify(data(seq))}\n\n`;
const GAP_EVENT = "event: gap\ndata: {}\n\n";

const page = (seqs: number[], cursor = "n", more = false): Response =>
  Response.json({ items: seqs.map(data), more, next: cursor });
const refusal = (status: number, code: string, headers: Record<string, string> = {}): Response =>
  Response.json({ error: { code, message: "m" } }, { status, headers });

/** A request the client made, and what became of its answer's body. */
interface Sent {
  url: URL;
  headers: Headers;
  signal: AbortSignal;
  cancelled: boolean;
}

type Step = (sent: Sent) => Response | Promise<Response>;

interface Feed {
  /** Ends the body in an error. */
  fails?: boolean;
  /** Leaves the body open after the chunks. */
  stays?: boolean;
}

/** A 200 event stream of the chunks. The body does not react to the request's signal. */
const events =
  (chunks: (string | Uint8Array)[], feed: Feed = {}): Step =>
  (sent) => {
    const left = chunks.map((c) => (typeof c === "string" ? new TextEncoder().encode(c) : c));
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        const chunk = left.shift();
        if (chunk !== undefined) controller.enqueue(chunk);
        else if (feed.fails) controller.error(new TypeError(`${TOKEN} ${AGENT_ID}`));
        else if (!feed.stays) controller.close();
        else return new Promise<void>(() => {});
        return undefined;
      },
      cancel() {
        sent.cancelled = true;
      },
    });
    return new Response(body, { headers: { "content-type": "text/event-stream" } });
  };

const answer =
  (response: Response): Step =>
  () =>
    response.clone();
const unreachable: Step = (sent) => {
  throw new TypeError(`${TOKEN} ${sent.url.href}`);
};
const timedOut: Step = () => {
  throw new DOMException(TOKEN, "TimeoutError");
};

/** Answers each request with the next step; the last one repeats. */
function script(...steps: Step[]) {
  const sent: Sent[] = [];
  const fetcher: typeof fetch = async (input, init = {}) => {
    const request: Sent = {
      url: new URL(input as string),
      headers: new Headers(init.headers),
      signal: init.signal as AbortSignal,
      cancelled: false,
    };
    sent.push(request);
    const step = steps.length > 1 ? steps.shift()! : steps[0]!;
    return step(request);
  };
  return {
    sent,
    fetcher,
    /** The `Last-Event-ID` of every stream request. */
    resumedAfter: () =>
      sent
        .filter((request) => request.headers.get("accept") === "text/event-stream")
        .map((request) => request.headers.get("last-event-id")),
  };
}

const made = (fetcher: typeof fetch, options: ClientOptions = {}): Client =>
  new Client("http://g", TOKEN, { fetch: fetcher, ...options });

const seqs = (...items: (Output | Gap)[]): (number | "gap")[] =>
  items.map((item) => (isGap(item) ? "gap" : item.seq));
const takeSeqs = async (stream: AsyncIterator<Output | Gap>, count: number) =>
  seqs(...(await take(stream, count)));

const printed = (value: unknown): string =>
  [String(value), JSON.stringify(value), inspect(value, { showHidden: true, depth: 9 })].join();

async function failureOf(stream: AsyncIterator<unknown>): Promise<Error> {
  const failure = await pull(stream).then(
    () => {
      throw new Error("it did not fail");
    },
    (error: unknown) => error as Error,
  );
  expect(printed(failure) + (failure.stack ?? "")).not.toContain("SENTINEL");
  expect(failure.cause).toBeUndefined();
  return failure;
}

const ended = async (stream: AsyncIterator<unknown>): Promise<boolean> =>
  (await pull(stream)).done === true;

afterEach(() => {
  vi.useRealTimers();
});

describe("streams", { timeout: TEST_MS }, () => {
  test("a reconnect resumes after the last output", async () => {
    const gateway = script(
      events([]),
      events([GAP_EVENT, output(4)]),
      events([output(9)], { fails: true }),
      events([output(12)], { stays: true }),
    );
    const stream = made(gateway.fetcher).agent("t", AGENT_ID).stream();

    expect(await takeSeqs(stream, 4)).toEqual(["gap", 4, 9, 12]);
    // None at first; 0 as long as no output was yielded.
    expect(gateway.resumedAfter()).toEqual([null, "0", "4", "9"]);
    await close(stream);
    expect(gateway.sent.every((sent) => sent.signal.aborted)).toBe(true);
  });

  test("lastSeq is sent until an output is yielded", async () => {
    const gateway = script(events([]), events([output(8)]), events([output(9)], { stays: true }));
    const stream = made(gateway.fetcher).agent("t", "a").stream({ lastSeq: 7 });

    expect(await takeSeqs(stream, 2)).toEqual([8, 9]);
    expect(gateway.resumedAfter()).toEqual(["7", "7", "8"]);
    await close(stream);
  });

  test.each([
    [Number.NaN, TypeError],
    [Infinity, TypeError],
    [1.5, TypeError],
    ["5", TypeError],
    [null, TypeError],
    [-1, RangeError],
    [2 ** 53, RangeError],
  ])("a lastSeq of %s is refused before anything is sent", (lastSeq, cls) => {
    const gateway = script(events([]));
    const agent = made(gateway.fetcher).agent("t", "a");

    expect(() => agent.stream({ lastSeq: lastSeq as number })).toThrow(cls);
    expect(gateway.sent).toHaveLength(0);
  });

  test.each([0, Number.MAX_SAFE_INTEGER])("a lastSeq of %i is sent", async (lastSeq) => {
    const gateway = script(events([output(1)], { stays: true }));
    const stream = made(gateway.fetcher).agent("t", "a").stream({ lastSeq });

    await next(stream);

    expect(gateway.resumedAfter()).toEqual([String(lastSeq)]);
    await close(stream);
  });

  test("a type stream yields a gap after a reconnect only", async () => {
    // The first attempt gets no answer: nothing was followed, so nothing was missed.
    const gateway = script(unreachable, events([output(1)]), events([output(2)], { stays: true }));
    const stream = made(gateway.fetcher).type("t").stream();

    expect(await takeSeqs(stream, 3)).toEqual([1, "gap", 2]);
    expect(gateway.resumedAfter()).toEqual([null, null, null]);
    expect(gateway.sent[0]!.url.pathname).toBe("/v1/types/t/outputs");
    await close(stream);
  });

  test("an unknown event is ignored", async () => {
    const gateway = script(events(["event: later\ndata: {not json\n\n", output(1)]));
    const stream = made(gateway.fetcher).agent("t", "a").stream();

    expect(await takeSeqs(stream, 1)).toEqual([1]);
    await close(stream);
  });

  test("outputs and gaps print no id and no payload", async () => {
    const gateway = script(events([GAP_EVENT, output(1)], { stays: true }));
    const stream = made(gateway.fetcher).agent("t", AGENT_ID).stream();

    const [gap, item] = await take(stream, 2);

    expect(gap).toBe(GAP);
    expect(isGap(gap!)).toBe(true);
    expect(item).toEqual(data(1));
    expect(inspect(item)).not.toContain("SENTINEL");
    await close(stream);
  });

  test("the iterators print nothing of the client or the agent", async () => {
    const client = made(script(events([output(1)], { stays: true })).fetcher);
    const streams = [
      client.agent("t", AGENT_ID).stream(),
      client.agent("t", AGENT_ID).follow({ cursor: "SENTINEL-CURSOR" }),
      client.type("t").stream(),
    ];
    for (const stream of streams) {
      expect(stream[Symbol.asyncIterator]()).toBe(stream);
      expect(printed(stream)).not.toContain("SENTINEL");
    }
  });

  test.each(["{not json", '{"seq": "SENTINEL-ID"}', "[1]"])(
    "an unreadable output %s throws",
    async (bad) => {
      const gateway = script(events([`event: output\ndata: ${bad}\n\n`], { stays: true }));
      const stream = made(gateway.fetcher).agent("t", AGENT_ID).stream();

      const failure = await failureOf(stream);

      expect(failure).toBeInstanceOf(UnexpectedResponse);
      expect(gateway.sent[0]!.cancelled).toBe(true);
      expect(gateway.sent[0]!.signal.aborted).toBe(true);
      expect(await ended(stream)).toBe(true);
    },
  );

  test.each([
    ["not_ready", answer(refusal(503, "not_ready"))],
    ["overloaded", answer(refusal(503, "overloaded", { "Retry-After": "0" }))],
    ["storage_unavailable", answer(refusal(503, "storage_unavailable"))],
    ["a proxy's 502", answer(new Response("<html>", { status: 502 }))],
    ["a proxy's 504", answer(new Response("<html>", { status: 504 }))],
    ["no connection", unreachable],
    ["a timeout", timedOut],
  ])("reconnects after %s are not bounded by maxRetries", async (_, step) => {
    const gateway = script(step, step, step, events([output(1)], { stays: true }));
    const stream = made(gateway.fetcher, { maxRetries: 0 }).agent("t", "a").stream();

    expect(await takeSeqs(stream, 1)).toEqual([1]);
    expect(gateway.sent).toHaveLength(4);
    await close(stream);
  });

  const refusals: [string, Response, new (...args: never[]) => Error][] = [
    ["400", refusal(400, "bad_request"), BadRequest],
    ["401", refusal(401, "unauthorized"), Unauthorized],
    ["403", refusal(403, "forbidden"), Forbidden],
    ["404", refusal(404, "not_found"), NotFound],
    ["500", refusal(500, "storage_error"), StorageFailed],
    ["302", new Response(null, { status: 302, headers: { location: "/x" } }), UnexpectedResponse],
    // Something that answers, but not with a stream.
    ["200 html", new Response("<html>"), UnexpectedResponse],
  ];

  test.each(refusals)("a %s ends stream() without a reconnect", async (_, response, cls) => {
    const gateway = script(answer(response));
    const stream = made(gateway.fetcher).agent("t", AGENT_ID).stream();

    expect(await failureOf(stream)).toBeInstanceOf(cls);
    expect(gateway.sent).toHaveLength(1);
  });

  test.each(refusals)("a %s on connect ends follow()", async (_, response, cls) => {
    const gateway = script(answer(page([])), answer(response));
    const stream = made(gateway.fetcher).agent("t", AGENT_ID).follow();

    expect(await failureOf(stream)).toBeInstanceOf(cls);
    expect(gateway.sent).toHaveLength(2);
  });

  test.each([
    ["no connection", unreachable, TransportError],
    ["503", answer(refusal(503, "not_ready")), NotReady],
  ])("maxReconnects throws the last error of %s", async (_, step, cls) => {
    const gateway = script(step);
    const stream = made(gateway.fetcher, { maxReconnects: 2 }).agent("t", AGENT_ID).stream();

    const failure = await failureOf(stream);

    expect(failure).toBeInstanceOf(cls);
    expect((failure as TransportError).idempotencyKey).toBeUndefined();
    expect(gateway.sent).toHaveLength(3);
    expect(await ended(stream)).toBe(true);
  });

  test("a stream that ends counts as a transport error", async () => {
    const gateway = script(events([]));
    const stream = made(gateway.fetcher, { maxReconnects: 0 }).agent("t", "a").stream();

    expect(await failureOf(stream)).toBeInstanceOf(TransportError);
    expect(gateway.sent[0]!.signal.aborted).toBe(true);
  });

  test("an event starts the count of reconnects again", async () => {
    const gateway = script(
      unreachable,
      events([output(1)]),
      unreachable,
      events([output(2)]),
      unreachable,
    );
    const stream = made(gateway.fetcher, { maxReconnects: 2 }).agent("t", "a").stream();

    expect(await takeSeqs(stream, 2)).toEqual([1, 2]);
    expect(await failureOf(stream)).toBeInstanceOf(TransportError);
  });

  test("a quiet stream that is closed again and again reaches maxReconnects", async () => {
    const gateway = script(events([": heartbeat\n\n"]));
    const stream = made(gateway.fetcher, { maxReconnects: 2 }).type("t").stream();

    expect(await takeSeqs(stream, 2)).toEqual(["gap", "gap"]);
    expect(await failureOf(stream)).toBeInstanceOf(TransportError);
    expect(gateway.sent).toHaveLength(3);
  });

  test("a gap of the gateway starts the count of reconnects again", async () => {
    const gateway = script(events([": heartbeat\n\n", GAP_EVENT]));
    const stream = made(gateway.fetcher, { maxReconnects: 1 }).agent("t", "a").stream();

    expect(await takeSeqs(stream, 4)).toEqual(["gap", "gap", "gap", "gap"]);
    await close(stream);
  });

  test("follow pages, then streams, and drops repeats", async () => {
    const gateway = script(
      answer(page([2, 3], "c1", true)),
      answer(page([5], "c2")),
      events([output(3), output(5), output(6)], { stays: true }),
    );
    const stream = made(gateway.fetcher).agent("t", "a").follow();

    expect(await takeSeqs(stream, 4)).toEqual([2, 3, 5, 6]);
    expect(gateway.sent.slice(0, 2).map((s) => s.url.searchParams.get("cursor"))).toEqual([
      null,
      "c1",
    ]);
    expect(gateway.resumedAfter()).toEqual(["5"]);
    await close(stream);
  });

  test("follow pages after a gap, and reads on from the same stream", async () => {
    const gateway = script(
      answer(page([], "c1")),
      events([GAP_EVENT, output(2), output(3), output(4)], { stays: true }),
      answer(page([1, 2, 3], "c2")),
    );
    const stream = made(gateway.fetcher).agent("t", "a").follow({ cursor: "c0" });

    expect(await takeSeqs(stream, 4)).toEqual([1, 2, 3, 4]);
    expect(gateway.sent.map((s) => s.url.searchParams.get("cursor"))).toEqual(["c0", null, "c1"]);
    expect(gateway.resumedAfter()).toEqual(["0"]);
    await close(stream);
  });

  test("follow waits out a gateway that is away while it pages", async () => {
    const gateway = script(
      unreachable,
      answer(refusal(503, "storage_unavailable")),
      answer(page([1], "c1")),
      events([GAP_EVENT, output(2)], { stays: true }),
      unreachable,
      unreachable,
      answer(page([1, 2], "c2")),
    );
    const stream = made(gateway.fetcher, { maxRetries: 0 }).agent("t", "a").follow();

    expect(await takeSeqs(stream, 2)).toEqual([1, 2]);
    await close(stream);
  });

  test("follow catches up after a gap while its stream dies, and resumes from the pages", async () => {
    let died = false;
    let diedBeforeCatchUpEnded = false;
    const dying: Step = () => {
      const chunks = [new TextEncoder().encode(GAP_EVENT)];
      const body = new ReadableStream<Uint8Array>({
        pull(controller) {
          const chunk = chunks.shift();
          if (chunk !== undefined) controller.enqueue(chunk);
          else {
            died = true;
            controller.error(new TypeError("gone"));
          }
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    };
    const gateway = script(
      answer(page([1], "c1")),
      dying,
      answer(page([2], "c2", true)),
      () => {
        diedBeforeCatchUpEnded = died;
        return page([3, 4], "c3");
      },
      events([output(3), output(4), output(5), output(6)], { stays: true }),
    );
    const stream = made(gateway.fetcher).agent("t", "a").follow();

    expect(await takeSeqs(stream, 6)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(diedBeforeCatchUpEnded).toBe(true);
    expect(gateway.sent.map((s) => s.url.searchParams.get("cursor"))).toEqual([
      null,
      null,
      "c1",
      "c2",
      null,
    ]);
    expect(gateway.resumedAfter()).toEqual(["1", "4"]);
    // Nothing more: the next is not one that was yielded.
    const more = stream.next();
    await close(stream);
    expect(await within(more, 1_000)).toEqual({ done: true, value: undefined });
  });

  test("follow reconnects after the last output", async () => {
    const gateway = script(
      answer(page([1], "c1")),
      events([output(2)], { fails: true }),
      events([output(3)], { stays: true }),
    );
    const stream = made(gateway.fetcher).agent("t", "a").follow();

    expect(await takeSeqs(stream, 3)).toEqual([1, 2, 3]);
    expect(gateway.resumedAfter()).toEqual(["1", "2"]);
    await close(stream);
  });

  test.each([
    ["403", answer(refusal(403, "forbidden")), Forbidden, 1],
    ["500", answer(refusal(500, "storage_error")), StorageFailed, 1],
    ["no connection", unreachable, TransportError, 2],
  ])("follow throws what its first page fails with: %s", async (_, step, cls, requests) => {
    const gateway = script(step);
    const stream = made(gateway.fetcher, { maxReconnects: 1 }).agent("t", AGENT_ID).follow();

    expect(await failureOf(stream)).toBeInstanceOf(cls);
    expect(gateway.sent).toHaveLength(requests);
  });

  test("follow refuses a page of what are not outputs", async () => {
    const gateway = script(answer(Response.json({ items: [{}], more: false, next: "n" })));
    const stream = made(gateway.fetcher).agent("t", "a").follow();

    expect(await failureOf(stream)).toBeInstanceOf(UnexpectedResponse);
  });
});

describe("a caller who stops early", { timeout: TEST_MS }, () => {
  const methods = ["stream", "follow"] as const;

  /** One output, then nothing. */
  const open = () =>
    script((sent) =>
      sent.headers.get("accept") === "text/event-stream"
        ? events([output(1)], { stays: true })(sent)
        : page([]),
    );

  /** Nothing is asked afterwards, and nothing is left to wake up. */
  async function expectStopped(gateway: ReturnType<typeof script>): Promise<void> {
    const opened = gateway.sent.at(-1)!;
    expect(opened.signal.aborted).toBe(true);
    expect(opened.cancelled).toBe(true);
    const asked = gateway.sent.length;
    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(120_000);
    expect(gateway.sent).toHaveLength(asked);
  }

  test.each(methods)("break out of for await: %s", async (method) => {
    vi.useFakeTimers();
    const gateway = open();
    const stream = made(gateway.fetcher).agent("t", "a")[method]();

    let got = 0;
    for await (const item of stream) {
      got += isGap(item) ? 0 : 1;
      break;
    }

    expect(got).toBe(1);
    await expectStopped(gateway);
    expect(await ended(stream)).toBe(true);
  });

  test.each(methods)("return() twice: %s", async (method) => {
    vi.useFakeTimers();
    const gateway = open();
    const stream = made(gateway.fetcher).agent("t", "a")[method]();
    await next(stream);

    await close(stream);
    await close(stream);

    await expectStopped(gateway);
    expect(await ended(stream)).toBe(true);
  });

  test.each(methods)("return() while a next() is waiting: %s", async (method) => {
    vi.useFakeTimers();
    const gateway = open();
    const stream = made(gateway.fetcher).agent("t", "a")[method]();
    await next(stream);
    const waiting = stream.next();
    await vi.advanceTimersByTimeAsync(10);

    await close(stream);

    expect(await within(waiting, 1_000)).toEqual({ done: true, value: undefined });
    await expectStopped(gateway);
  });

  test.each(methods)("abort while a next() is waiting: %s", async (method) => {
    vi.useFakeTimers();
    const gateway = open();
    const caller = new AbortController();
    const stream = made(gateway.fetcher).agent("t", "a")[method]({ signal: caller.signal });
    await next(stream);
    const waiting = stream.next().catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10);

    caller.abort();

    const failure = await within(waiting, 1_000);
    expect(failure).toBe(caller.signal.reason);
    expect((failure as Error).name).toBe("AbortError");
    await expectStopped(gateway);
    expect(await ended(stream)).toBe(true);
  });

  test("abort between two next() closes at once, and the next throws the reason", async () => {
    vi.useFakeTimers();
    const gateway = script(events([output(1), output(2)], { stays: true }));
    const caller = new AbortController();
    const stream = made(gateway.fetcher).agent("t", "a").stream({ signal: caller.signal });
    await next(stream);

    caller.abort(new Error("enough"));

    await expectStopped(gateway);
    await expect(pull(stream)).rejects.toThrow("enough");
    expect(await ended(stream)).toBe(true);
  });

  test("abort while waiting for the headers", async () => {
    vi.useFakeTimers();
    const gateway = script(
      (sent) =>
        new Promise<Response>((_, reject) => {
          sent.signal.addEventListener("abort", () => reject(sent.signal.reason));
        }),
    );
    const caller = new AbortController();
    const stream = made(gateway.fetcher).type("t").stream({ signal: caller.signal });
    const waiting = stream.next().catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10);

    caller.abort();

    expect(await within(waiting, 1_000)).toBe(caller.signal.reason);
    expect(gateway.sent[0]!.signal.aborted).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    expect(gateway.sent).toHaveLength(1);
  });

  test.each(["return", "abort"])("%s during a backoff leaves no timer", async (how) => {
    vi.useFakeTimers();
    const gateway = script(answer(refusal(503, "not_ready", { "Retry-After": "20" })));
    const caller = new AbortController();
    const stream = made(gateway.fetcher).agent("t", "a").stream({ signal: caller.signal });
    const waiting = stream.next().catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10);
    expect(vi.getTimerCount()).toBe(1);

    if (how === "abort") caller.abort();
    else await close(stream);

    const result = await within(waiting, 1_000);
    if (how === "abort") expect(result).toBe(caller.signal.reason);
    else expect(result).toEqual({ done: true, value: undefined });
    expect(vi.getTimerCount()).toBe(0);
    expect(gateway.sent).toHaveLength(1);
  });

  /** A request that gets no answer until its signal aborts. */
  const hanging: Step = (sent) =>
    new Promise<Response>((_, reject) => {
      sent.signal.addEventListener("abort", () => reject(sent.signal.reason));
    });

  /** The request in flight is given up: nothing is asked after it and nothing is left. */
  async function expectGivenUp(
    gateway: ReturnType<typeof script>,
    stream: ItemStream<unknown>,
    requests: number,
    how: string,
    caller: AbortController,
  ): Promise<void> {
    const waiting = stream.next().catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10);
    expect(gateway.sent).toHaveLength(requests);
    const pending = gateway.sent.at(-1)!;
    expect(pending.signal.aborted).toBe(false);

    if (how === "abort") caller.abort();
    else await close(stream);

    const result = await within(waiting, 1_000);
    if (how === "abort") expect(result).toBe(caller.signal.reason);
    else expect(result).toEqual({ done: true, value: undefined });
    expect(pending.signal.aborted).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(120_000);
    expect(gateway.sent).toHaveLength(requests);
    expect(await ended(stream)).toBe(true);
  }

  test.each([
    [
      "stream()",
      1,
      (client: Client, signal: AbortSignal) => client.agent("t", "a").stream({ signal }),
    ],
    [
      "a type's stream()",
      1,
      (client: Client, signal: AbortSignal) => client.type("t").stream({ signal }),
    ],
    [
      "follow()",
      2,
      (client: Client, signal: AbortSignal) => client.agent("t", "a").follow({ signal }),
    ],
  ])("return() during the headers wait of %s", async (_, requests, open) => {
    vi.useFakeTimers();
    // follow() reads a page first.
    const gateway = requests === 2 ? script(answer(page([])), hanging) : script(hanging);
    const caller = new AbortController();

    const stream = open(made(gateway.fetcher), caller.signal);

    await expectGivenUp(gateway, stream, requests, "return", caller);
  });

  test.each(["abort", "return"])("%s during the first page read of follow()", async (how) => {
    vi.useFakeTimers();
    const gateway = script(hanging);
    const caller = new AbortController();
    const stream = made(gateway.fetcher).agent("t", "a").follow({ signal: caller.signal });

    await expectGivenUp(gateway, stream, 1, how, caller);
  });

  test.each(["abort", "return"])("%s during a page read after a gap of follow()", async (how) => {
    vi.useFakeTimers();
    const gateway = script(answer(page([])), events([GAP_EVENT], { stays: true }), hanging);
    const caller = new AbortController();
    const stream = made(gateway.fetcher).agent("t", "a").follow({ signal: caller.signal });

    await expectGivenUp(gateway, stream, 3, how, caller);

    expect(gateway.sent[1]!.cancelled).toBe(true);
    expect(gateway.sent[1]!.signal.aborted).toBe(true);
  });

  test("a stream that was aborted or closed before it was read asks for nothing", async () => {
    const gateway = script(answer(refusal(403, "forbidden")));
    const agent = made(gateway.fetcher).agent("t", "a");
    const aborted = agent.follow({ signal: AbortSignal.abort() });
    const closed = agent.stream();
    await close(closed);

    await expect(pull(aborted)).rejects.toThrow(expect.objectContaining({ name: "AbortError" }));
    expect(await ended(closed)).toBe(true);
    expect(gateway.sent).toHaveLength(0);
  });

  test("a signal that outlives its streams holds no listener of theirs", async () => {
    const caller = new AbortController();
    const added = vi.spyOn(caller.signal, "addEventListener");
    const removed = vi.spyOn(caller.signal, "removeEventListener");
    const gateway = script(events([output(1)]), events([output(2)], { stays: true }));
    const stream = made(gateway.fetcher).agent("t", "a").stream({ signal: caller.signal });
    await take(stream, 2);

    await close(stream);

    expect(removed.mock.calls.length).toBeGreaterThanOrEqual(added.mock.calls.length);
    for (const [, listener] of added.mock.calls) {
      expect(removed.mock.calls.map((call) => call[1])).toContain(listener);
    }
  });

  test("a signal of null is no signal", async () => {
    const gateway = script(unreachable);
    const agent = made(gateway.fetcher, { maxRetries: 0, maxReconnects: 0 }).agent("t", AGENT_ID);
    const signal = null as unknown as AbortSignal;

    const failure = await within(
      agent.send({}, { signal, idempotencyKey: "key" }).catch((error: unknown) => error),
    );
    expect(failure).toBeInstanceOf(TransportError);
    expect((failure as TransportError).idempotencyKey).toBe("key");
    expect(await failureOf(agent.stream({ signal }))).toBeInstanceOf(TransportError);
    expect(await failureOf(agent.follow({ signal }))).toBeInstanceOf(TransportError);
  });
});

describe("the idle timeout", { timeout: TEST_MS }, () => {
  test("is 45 s, and comments count as something heard", async () => {
    vi.useFakeTimers();
    let feed!: ReadableStreamDefaultController<Uint8Array>;
    const gateway = script(
      () =>
        new Response(new ReadableStream<Uint8Array>({ start: (c) => void (feed = c) }), {
          headers: { "content-type": "text/event-stream" },
        }),
      events([output(1)], { stays: true }),
    );
    const stream = made(gateway.fetcher).agent("t", "a").stream();
    const waiting = stream.next();

    for (let beat = 0; beat < 5; beat += 1) {
      await vi.advanceTimersByTimeAsync(44_000);
      feed.enqueue(new TextEncoder().encode(":\n\n"));
    }
    await vi.advanceTimersByTimeAsync(44_999);
    expect(gateway.sent).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1_000);

    expect((await within(waiting, 1_000)).value).toEqual(data(1));
    expect(gateway.sent).toHaveLength(2);
    expect(gateway.sent[0]!.signal.aborted).toBe(true);
    await close(stream);
    expect(vi.getTimerCount()).toBe(0);
  });

  test("does not run while the caller is not reading, nor does timeoutMs apply", async () => {
    vi.useFakeTimers();
    const gateway = script(events([output(1), output(2)], { stays: true }));
    const stream = made(gateway.fetcher, { timeoutMs: 1 }).agent("t", "a").stream();
    await next(stream);

    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(600_000);

    expect(seqs(await next(stream))).toEqual([2]);
    expect(gateway.sent).toHaveLength(1);
    await close(stream);
  });

  test.each([0, -1, 1.5, Number.NaN, Infinity, 2 ** 31])("idleTimeoutMs %s is refused", (value) => {
    expect(() => new Client("http://g", undefined, { idleTimeoutMs: value })).toThrow(RangeError);
  });
});

/** A server on real sockets, closed with every connection of it. */
async function serving<T>(
  handle: (request: IncomingMessage, response: ServerResponse) => void,
  use: (url: string, connections: () => number) => Promise<T>,
): Promise<T> {
  let accepted = 0;
  const server = createServer(handle);
  server.on("connection", () => (accepted += 1));
  await within(new Promise<void>((done) => server.listen(0, "127.0.0.1", done)));
  try {
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    return await use(url, () => accepted);
  } finally {
    const closed = new Promise((done) => server.close(done));
    server.closeAllConnections();
    await within(closed);
  }
}

const streamHeaders = { "content-type": "text/event-stream" };

describe("over real sockets", { timeout: TEST_MS }, () => {
  test.each([
    ["silent after its headers", true],
    ["that never answers", false],
  ])("a server %s is left for the idle timeout", async (_, headers) => {
    let asked = 0;
    await serving(
      (_request, response) => {
        asked += 1;
        if (headers) response.writeHead(200, streamHeaders).flushHeaders();
      },
      async (url) => {
        const client = new Client(url, TOKEN, { maxReconnects: 1, idleTimeoutMs: 200 });
        const failure = await failureOf(client.agent("t", AGENT_ID).stream());

        expect(failure).toBeInstanceOf(TransportError);
        expect((failure as TransportError).causeType).toBe("TimeoutError");
        expect(asked).toBe(2);
      },
    );
  });

  test("return() and break close the connection", async () => {
    let closed = 0;
    await serving(
      (_request, response) => {
        response.writeHead(200, streamHeaders).write(output(1));
        response.on("close", () => (closed += 1));
      },
      async (url) => {
        const agent = new Client(url, TOKEN).agent("t", "a");
        const stream = agent.stream();
        await next(stream);
        await close(stream);
        await until(() => closed === 1, 5_000);

        const read = async () => {
          for await (const _ of agent.stream()) break;
        };
        await within(read());
        await until(() => closed === 2, 5_000);
      },
    );
  });

  test("open streams do not block a send", async () => {
    let streams = 0;
    await serving(
      (request, response) => {
        if (request.method === "POST") {
          request.resume();
          response
            .writeHead(202, { "content-type": "application/json" })
            .end('{"status":"stored","partition":0,"offset":1}');
        } else {
          streams += 1;
          response.writeHead(200, streamHeaders).write(output(1));
        }
      },
      async (url, connections) => {
        const client = new Client(url, TOKEN, { timeoutMs: 5_000, maxRetries: 0 });
        // More than the 100 that the Python SDK's HTTP library pools by default.
        const open = Array.from({ length: 110 }, (_, i) => client.agent("t", `a${i}`).stream());
        try {
          for (const stream of open) await next(stream, 10_000);

          const sent = await within(client.agent("t", "a").send(1), 10_000);

          expect(sent.kind).toBe("stored");
          expect(streams).toBe(110);
          expect(connections()).toBe(111);
        } finally {
          await Promise.all(open.map(close));
          await sleep(0);
        }
      },
    );
  });
});
