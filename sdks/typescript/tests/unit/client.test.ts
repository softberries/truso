// The client over a scripted `fetch`: the retry loop, keys, aborts and timeouts.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { inspect } from "node:util";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import {
  ApiError,
  BadRequest,
  Client,
  type ClientOptions,
  NotReady,
  Overloaded,
  Rejected,
  StorageUnavailable,
  TransportError,
  TrusoError,
  UnexpectedResponse,
  WaitNotOpen,
} from "../../src/index.js";

const TOKEN = "SENTINEL-TOKEN";
const AGENT_ID = "SENTINEL-ID";
const PAYLOAD = "SENTINEL-PAYLOAD";

type Step = (init: RequestInit) => Promise<Response>;

const answer =
  (status: number, body: string, headers: Record<string, string> = {}): Step =>
  () =>
    Promise.resolve(new Response(body, { status, headers }));
const json = (status: number, value: unknown, headers: Record<string, string> = {}): Step =>
  answer(status, JSON.stringify(value), headers);
const error = (status: number, code: string, headers: Record<string, string> = {}): Step =>
  json(status, { error: { code, message: "m" } }, headers);
const now = (status: number, code: string): Step => error(status, code, { "Retry-After": "0" });
/** The error of a stored command that was decided against. */
const decided = (status: number, code: string): Step =>
  json(status, {
    status: "rejected",
    partition: 0,
    offset: 1,
    reason: code,
    error: { code, message: "m" },
  });
const stored = json(202, { status: "stored", partition: 0, offset: 1 });
const emptyPage = json(200, { items: [], next: "c", more: false });

/** Fails as `fetch` does, with an error that quotes what was sent. */
const refused: Step = () => Promise.reject(new TypeError(`fetch failed ${TOKEN} ${AGENT_ID}`));
/** Never answers; rejects when the signal it was given aborts, as `fetch` does. */
const hang: Step = (init) =>
  new Promise((_, reject) => {
    const signal = init.signal;
    if (signal === null || signal === undefined) return;
    if (signal.aborted) reject(signal.reason);
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
/** Answers the headers and never the body. */
const hangingBody: Step = (init) =>
  Promise.resolve(
    new Response(
      new ReadableStream({
        start(controller) {
          init.signal?.addEventListener("abort", () => controller.error(init.signal?.reason));
        },
      }),
      { status: 202 },
    ),
  );

/** Answers each request with the next step; the last one repeats. */
class Script {
  steps: Step[];
  requests: { url: string; init: RequestInit; headers: Headers }[] = [];

  constructor(...steps: Step[]) {
    this.steps = steps;
  }

  fetch: typeof fetch = (input, init = {}) => {
    this.requests.push({ url: String(input), init, headers: new Headers(init.headers) });
    const step = this.steps.length > 1 ? this.steps.shift() : this.steps[0];
    return step!(init);
  };

  client(options: ClientOptions = {}): Client {
    return new Client("http://g", TOKEN, { fetch: this.fetch, ...options });
  }
}

async function failureOf(promise: Promise<unknown>): Promise<unknown> {
  return promise.then(
    () => {
      throw new Error("it did not fail");
    },
    (failure: unknown) => failure,
  );
}

async function trusoFailureOf(promise: Promise<unknown>): Promise<TrusoError> {
  const failure = await failureOf(promise);
  expect(failure).toBeInstanceOf(TrusoError);
  return failure as TrusoError;
}

const maybeStoredOf = (failure: unknown): unknown =>
  (failure as { maybeStored?: unknown }).maybeStored;

async function drain<T>(items: AsyncIterable<T>): Promise<T[]> {
  const found: T[] = [];
  for await (const item of items) found.push(item);
  return found;
}

const printed = (value: unknown): string =>
  [
    String(value),
    JSON.stringify(value),
    inspect(value),
    inspect(value, { depth: 10, showHidden: true }),
    (value as { message?: string }).message ?? "",
    (value as { stack?: string }).stack ?? "",
  ].join("\n");

beforeEach(() => {
  // No backoff, so that no test sleeps.
  vi.spyOn(Math, "random").mockReturnValue(0);
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

const AMBIGUOUS: [string, Step][] = [
  ["a timeout", () => Promise.reject(new DOMException("x", "TimeoutError"))],
  ["a refused connection", refused],
  ["503 storage_unavailable", now(503, "storage_unavailable")],
  ["a proxy's 502", answer(502, "bad gateway", { "Retry-After": "0" })],
];

describe("the retry loop", () => {
  const LAST: [Step, typeof ApiError][] = [
    [now(503, "overloaded"), Overloaded],
    [now(503, "not_ready"), NotReady],
    [error(400, "bad_request"), BadRequest],
  ];
  for (const [name, first] of AMBIGUOUS) {
    for (const [last, cls] of LAST) {
      test(`maybeStored is carried from ${name} to ${cls.name}`, async () => {
        const script = new Script(first, last);
        const agent = script.client({ maxRetries: 2 }).agent("t", "a");

        const failure = await failureOf(agent.send(1));

        expect(failure).toBeInstanceOf(cls);
        expect(maybeStoredOf(failure)).toBe(true);
      });
    }
  }

  test("maybeStored stays false when nothing was sent to storage", async () => {
    const script = new Script(now(503, "overloaded"));

    const failure = await failureOf(script.client({ maxRetries: 2 }).agent("t", "a").send(1));

    expect(failure).toBeInstanceOf(Overloaded);
    expect(maybeStoredOf(failure)).toBe(false);
    expect(script.requests).toHaveLength(3);
  });

  test("reads never have maybeStored", async () => {
    const script = new Script(refused, now(503, "overloaded"));
    const agent = script.client({ maxRetries: 2 }).agent("t", "a");

    const failure = await failureOf(drain(agent.outputs()));

    expect(failure).toBeInstanceOf(Overloaded);
    expect(maybeStoredOf(failure)).toBe(false);
    expect(script.requests).toHaveLength(3);
  });

  test("a retried send keeps its key and its body", async () => {
    const script = new Script(refused, now(503, "overloaded"), stored);

    const outcome = await script.client().agent("t", "a").send({ a: 1 });

    const keys = script.requests.map((request) => request.headers.get("Idempotency-Key"));
    expect(keys).toEqual(Array(3).fill(outcome.idempotencyKey));
    expect(new Set(script.requests.map((request) => String(request.init.body))).size).toBe(1);
  });

  for (const [name, first] of AMBIGUOUS) {
    for (const method of ["erase", "regenerate"] as const) {
      test(`${method} is not repeated after ${name}`, async () => {
        const script = new Script(first, stored);

        const failure = await trusoFailureOf(script.client().agent("t", "a")[method]());

        expect(script.requests).toHaveLength(1);
        expect(maybeStoredOf(failure)).toBe(true);
      });
    }
  }

  for (const [name, step] of [
    ["a 501 page", answer(501, "<html>")],
    ["500 storage_error", error(500, "storage_error")],
  ] as const) {
    test(`${name} is not retried`, async () => {
      const script = new Script(step);

      await trusoFailureOf(script.client().agent("t", "a").send(1));

      expect(script.requests).toHaveLength(1);
    });
  }

  for (const status of [502, 503, 504]) {
    test(`a proxy's ${status} is retried`, async () => {
      const proxy = answer(status, "<html>");
      const sending = new Script(proxy, stored);
      const reading = new Script(proxy);

      const outcome = await sending.client({ maxRetries: 1 }).agent("t", "a").send(1);
      const failure = await failureOf(
        drain(reading.client({ maxRetries: 1 }).agent("t", "a").outputs()),
      );

      expect(outcome.kind).toBe("stored");
      expect(failure).toBeInstanceOf(UnexpectedResponse);
      expect(maybeStoredOf(failure)).toBe(false);
      expect(sending.requests).toHaveLength(2);
      expect(reading.requests).toHaveLength(2);
    });
  }

  test("a retried reply that finds the wait closed says so", async () => {
    const script = new Script(refused, decided(409, "wait_not_open"));

    const failure = await failureOf(script.client().agent("t", "a").reply("w", "yes"));

    expect(failure).toBeInstanceOf(WaitNotOpen);
    expect((failure as WaitNotOpen).afterRetry).toBe(true);
    expect(maybeStoredOf(failure)).toBe(true);
  });

  test("Retry-After is waited out", async () => {
    vi.useFakeTimers();
    const script = new Script(error(503, "overloaded", { "Retry-After": "2" }), stored);
    const sending = script.client().agent("t", "a").send(1);

    await vi.advanceTimersByTimeAsync(1_999);
    expect(script.requests).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);

    expect((await sending).kind).toBe("stored");
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("the key on errors", () => {
  const FAILS: [string, Step, new (...args: never[]) => TrusoError][] = [
    ["a refused connection", refused, TransportError],
    ["a timeout of the SDK", hang, TransportError],
    ["503 storage_unavailable", now(503, "storage_unavailable"), StorageUnavailable],
    ["503 not_ready", now(503, "not_ready"), NotReady],
    ["400", error(400, "bad_request"), BadRequest],
    ["a new code", error(418, "new_code"), ApiError],
    ["409", decided(409, "wait_not_open"), WaitNotOpen],
    ["422", decided(422, "rejected"), Rejected],
    ["a page that is not the gateway's", answer(200, "<html>"), UnexpectedResponse],
  ];

  for (const [name, step, cls] of FAILS) {
    for (const given of [undefined, "SENTINEL-KEY"]) {
      for (const method of ["send", "reply"] as const) {
        const how = given === undefined ? "a generated" : "a given";
        test(`${method} failing with ${name} holds ${how} key and shows it nowhere`, async () => {
          const script = new Script(step);
          const agent = script.client({ maxRetries: 1, timeoutMs: 5 }).agent("t", "a");
          const call = (idempotencyKey: string | undefined) =>
            method === "send"
              ? agent.send(1, { idempotencyKey })
              : agent.reply("w", 1, { idempotencyKey });

          const failure = await trusoFailureOf(call(given));

          expect(failure).toBeInstanceOf(cls);
          const keys = new Set(script.requests.map((r) => r.headers.get("Idempotency-Key")));
          expect(keys.size).toBe(1);
          const [key] = keys;
          expect(failure.idempotencyKey).toBe(key);
          if (given !== undefined) expect(key).toBe(given);
          expect(Object.keys(failure)).not.toContain("idempotencyKey");
          expect(printed(failure)).not.toContain(key);

          // Sent again with that key, it is the same command.
          script.steps = [stored];
          await call(failure.idempotencyKey);
          expect(script.requests.at(-1)?.headers.get("Idempotency-Key")).toBe(key);
        });
      }
    }

    test(`a call without a key failing with ${name} holds none`, async () => {
      const client = new Script(step).client({ maxRetries: 0, timeoutMs: 5 });
      const agent = client.agent("t", "a");
      for (const call of [
        () => agent.erase(),
        () => agent.regenerate(),
        () => drain(agent.outputs()),
        () => client.type("t").owners(),
      ]) {
        const failure = await trusoFailureOf(call());
        expect(failure.idempotencyKey).toBeUndefined();
      }
    });
  }
});

describe("a caller's abort", () => {
  const calls: [string, (client: Client, signal: AbortSignal) => Promise<unknown>][] = [
    ["send", (client, signal) => client.agent("t", "a").send(1, { signal })],
    ["reply", (client, signal) => client.agent("t", "a").reply("w", 1, { signal })],
    ["erase", (client, signal) => client.agent("t", "a").erase({ signal })],
    ["regenerate", (client, signal) => client.agent("t", "a").regenerate({ signal })],
    ["outputs", (client, signal) => drain(client.agent("t", "a").outputs({ signal }))],
    ["journal", (client, signal) => drain(client.agent("t", "a").journal({ signal }))],
    ["dead", (client, signal) => drain(client.type("t").dead({ signal }))],
    ["owners", (client, signal) => client.type("t").owners({ signal })],
    ["ready", (client, signal) => client.ready({ signal })],
  ];

  for (const [name, call] of calls) {
    test(`${name} in flight rejects with the AbortError and is not retried`, async () => {
      const script = new Script(hang);
      const abort = new AbortController();
      const failing = failureOf(call(script.client(), abort.signal));

      abort.abort();
      const failure = await failing;

      expect(failure).toBe(abort.signal.reason);
      expect((failure as Error).name).toBe("AbortError");
      expect(script.requests).toHaveLength(1);
    });

    test(`${name} with a signal already aborted sends nothing`, async () => {
      const script = new Script(hang);
      const reason = new Error("mine");

      const failure = await failureOf(call(script.client(), AbortSignal.abort(reason)));

      expect(failure).toBe(reason);
      expect(script.requests).toHaveLength(0);
    });
  }

  test("interrupts a backoff and leaves no timer", async () => {
    vi.useFakeTimers();
    const script = new Script(error(503, "overloaded", { "Retry-After": "30" }), stored);
    const abort = new AbortController();
    const failing = failureOf(script.client().agent("t", "a").send(1, { signal: abort.signal }));
    await vi.advanceTimersByTimeAsync(10);

    abort.abort();

    expect(await failing).toBe(abort.signal.reason);
    expect(script.requests).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  test("while the body is read is rethrown as it is", async () => {
    const script = new Script(hangingBody);
    const abort = new AbortController();
    const reason = { mine: true };
    const failing = failureOf(script.client().agent("t", "a").send(1, { signal: abort.signal }));
    await new Promise((resolve) => setTimeout(resolve, 5));

    abort.abort(reason);

    expect(await failing).toBe(reason);
    expect(reason).toEqual({ mine: true });
  });

  test("with a reason that is an error of this SDK, leaves it unchanged", async () => {
    const reason = new TransportError(new TypeError(), { maybeStored: false });
    const script = new Script(hang);
    const abort = new AbortController();
    const failing = failureOf(script.client().agent("t", "a").send(1, { signal: abort.signal }));

    abort.abort(reason);

    expect(await failing).toBe(reason);
    expect(reason.idempotencyKey).toBeUndefined();
    expect(reason.maybeStored).toBe(false);
    expect(script.requests).toHaveLength(1);
  });

  test("does not stay listened to after the call", async () => {
    const abort = new AbortController();
    const added = vi.spyOn(abort.signal, "addEventListener");
    const removed = vi.spyOn(abort.signal, "removeEventListener");
    const script = new Script(now(503, "overloaded"), stored);

    await script.client().agent("t", "a").send(1, { signal: abort.signal });

    expect(added.mock.calls.length).toBeGreaterThan(0);
    expect(removed.mock.calls.length).toBe(added.mock.calls.length);
  });
});

describe("the SDK's timeout", () => {
  for (const [name, step] of [
    ["no answer", hang],
    ["no body", hangingBody],
  ] as const) {
    test(`with ${name} is a TransportError with maybeStored, and is retried`, async () => {
      vi.useFakeTimers();
      const script = new Script(step);
      const abort = new AbortController();
      const agent = script.client({ timeoutMs: 1_000, maxRetries: 1 }).agent("t", "a");
      const failing = failureOf(agent.send(1, { signal: abort.signal }));

      await vi.advanceTimersByTimeAsync(2_001);
      const failure = await failing;

      expect(failure).toBeInstanceOf(TransportError);
      expect((failure as TransportError).causeType).toBe("TimeoutError");
      expect(maybeStoredOf(failure)).toBe(true);
      expect(script.requests).toHaveLength(2);
      expect(vi.getTimerCount()).toBe(0);
    });
  }

  test("on a read has no maybeStored", async () => {
    const client = new Script(hang).client({ timeoutMs: 1, maxRetries: 0 });

    const failure = await failureOf(client.type("t").owners());

    expect(failure).toBeInstanceOf(TransportError);
    expect(maybeStoredOf(failure)).toBe(false);
  });

  const WAITING: [string, (client: Client) => Promise<unknown>, number][] = [
    ["a stored send", (c) => c.agent("t", "a").send(1), 1_000],
    ["a waiting send", (c) => c.agent("t", "a").send(1, { wait: "processed" }), 65_000],
    [
      "a waiting reply",
      (c) => c.agent("t", "a").reply("w", 1, { wait: "output", waitTimeoutMs: 100 }),
      35_100,
    ],
    ["a waiting erase", (c) => c.agent("t", "a").erase({ wait: "processed" }), 65_000],
    [
      "a waiting regenerate",
      (c) => c.agent("t", "a").regenerate({ wait: "processed", waitTimeoutMs: 100_000 }),
      135_000,
    ],
  ];
  for (const [name, call, ms] of WAITING) {
    test(`${name} is given ${ms} ms`, async () => {
      vi.useFakeTimers();
      let failed = false;
      const client = new Script(hang).client({ timeoutMs: 1_000, maxRetries: 0 });
      void call(client).catch(() => (failed = true));

      await vi.advanceTimersByTimeAsync(ms - 1);
      expect(failed).toBe(false);
      await vi.advanceTimersByTimeAsync(1);

      expect(failed).toBe(true);
    });
  }

  test("a wait beyond what a timer holds does not fire at once", async () => {
    vi.useFakeTimers();
    let failed = false;
    const agent = new Script(hang).client({ maxRetries: 0 }).agent("t", "a");
    const abort = new AbortController();
    void agent
      .send(1, { wait: "processed", waitTimeoutMs: 2 ** 40, signal: abort.signal })
      .catch(() => (failed = true));

    await vi.advanceTimersByTimeAsync(1_000_000);

    expect(failed).toBe(false);
    abort.abort();
  });
});

describe("requests and answers", () => {
  test("redirects are not followed", async () => {
    const seen: string[] = [];
    const server = createServer((request, response) => {
      seen.push(request.url ?? "");
      response.writeHead(307, { Location: "/SENTINEL-LOCATION" }).end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const { port } = server.address() as AddressInfo;
      const client = new Client(`http://127.0.0.1:${port}`, TOKEN, { timeoutMs: 5_000 });

      const failure = await failureOf(client.agent("t", "a").send(1));

      expect(failure).toBeInstanceOf(UnexpectedResponse);
      expect((failure as UnexpectedResponse).status).toBe(307);
      expect(printed(failure)).not.toContain("SENTINEL");
      expect(seen).toHaveLength(1);
    } finally {
      server.closeAllConnections();
      server.close();
    }
  });

  test("a browser's opaque redirect is an UnexpectedResponse", async () => {
    // What a browser gives for `redirect: "manual"`; `Response` cannot be built with status 0.
    const opaque = {
      status: 0,
      headers: new Headers(),
      arrayBuffer: async () => new ArrayBuffer(0),
    };
    const script = new Script(() => Promise.resolve(opaque as Response));

    const failure = await failureOf(script.client().agent("t", "a").send(1));

    expect(failure).toBeInstanceOf(UnexpectedResponse);
    expect(maybeStoredOf(failure)).toBe(true);
    expect(script.requests[0]?.init.redirect).toBe("manual");
  });

  test("a transport error shows nothing of the request", async () => {
    const agent = new Script(refused).client({ maxRetries: 0 }).agent("t", AGENT_ID);

    const failure = await failureOf(agent.send(PAYLOAD));

    expect(failure).toBeInstanceOf(TransportError);
    expect((failure as TransportError).causeType).toBe("TypeError");
    expect((failure as Error).cause).toBeUndefined();
    expect(printed(failure)).not.toContain("SENTINEL");
  });

  for (const [name, step, expected] of [
    ["200", answer(200, ""), true],
    ["503", error(503, "not_ready"), false],
    ["a redirect", answer(302, ""), false],
    ["no connection", refused, false],
  ] as const) {
    test(`ready is one attempt without the token: ${name}`, async () => {
      const script = new Script(step);

      expect(await script.client().ready()).toBe(expected);

      expect(script.requests.map((request) => request.url)).toEqual(["http://g/readyz"]);
      expect(script.requests[0]?.headers.has("Authorization")).toBe(false);
    });
  }

  test("a base URL below a path is kept, and the default wait is stored", async () => {
    const script = new Script(stored);
    const client = new Client("http://g/truso//", undefined, { fetch: script.fetch });

    await client.agent("t", "a/b ..").send(1);

    expect(script.requests[0]?.url).toBe(
      "http://g/truso/v1/types/t/agents/a%2Fb%20../commands?wait=stored",
    );
    expect(script.requests[0]?.headers.has("Authorization")).toBe(false);
    expect(script.requests[0]?.headers.get("User-Agent")).toBe("truso-typescript/0.0.0");
  });

  test("fetch is not called on the client", async () => {
    let self: unknown = "unset";
    const fetcher = function (this: unknown) {
      self = this;
      return stored({});
    };

    await new Client("http://g", TOKEN, { fetch: fetcher }).agent("t", "a").send(1);

    expect(self).toBeUndefined();
  });

  test("an empty type, id or wait id is refused", async () => {
    const script = new Script(stored);
    const client = script.client();

    expect(() => client.agent("", "a")).toThrow(RangeError);
    expect(() => client.agent("t", "")).toThrow(RangeError);
    expect(() => client.type("")).toThrow(RangeError);
    await expect(client.agent("t", "a").reply("", 1)).rejects.toThrow(RangeError);
    expect(script.requests).toHaveLength(0);
  });

  // The example of the README's "Errors".
  test.each([
    ["no answer", refused, true],
    ["a 500", error(500, "storage_error"), true],
    ["a 503 storage_unavailable", now(503, "storage_unavailable"), true],
    ["a proxy's 502", answer(502, "<html>"), true],
    ["an unreadable 200", answer(200, "?"), true],
    ["a 400", error(400, "bad_request"), false],
    ["a 503 not_ready", now(503, "not_ready"), false],
  ])("a command that may be stored can be repeated by maybeStored: %s", async (_, step, again) => {
    const script = new Script(step, stored);
    const agent = script.client({ maxRetries: 0 }).agent("t", "a");

    try {
      await agent.send(1);
    } catch (failure) {
      if (failure instanceof TrusoError && failure.maybeStored && failure.idempotencyKey) {
        await agent.send(1, { idempotencyKey: failure.idempotencyKey });
      }
    }

    expect(script.requests).toHaveLength(again ? 2 : 1);
    const keys = script.requests.map((request) => request.headers.get("Idempotency-Key"));
    expect(new Set(keys).size).toBe(1);
  });

  test.each([undefined, null, 7, ["SENTINEL"]])(
    "a type, id or wait id that is not a string is refused without quoting it: case %#",
    async (value) => {
      const script = new Script(stored);
      const client = script.client();
      const wrong = value as unknown as string;

      for (const call of [
        async () => client.agent(wrong, "a"),
        async () => client.agent("t", wrong),
        async () => client.type(wrong),
        () => client.agent("t", "a").reply(wrong, 1),
      ]) {
        const failure = await failureOf(call());
        expect(failure).toBeInstanceOf(TypeError);
        expect((failure as Error).message).toBe(
          "an agent type, an agent id and a wait id are strings",
        );
      }
      expect(script.requests).toHaveLength(0);
    },
  );

  // The gateway answers these, as it does for the Python SDK.
  test("a limit, a cursor, a generator and a wait are sent as they are given", async () => {
    const script = new Script(emptyPage, stored);
    const agent = script.client().agent("t", "a");

    await drain(agent.outputs({ cursor: "?", limit: 1.5 }));
    await agent.regenerate({ generator: "", wait: "later" as "stored" });

    expect(script.requests.map((request) => new URL(request.url).search)).toEqual([
      "?cursor=%3F&limit=1.5",
      "?wait=later&generator=",
    ]);
  });

  for (const [value, cls] of [
    [-1, RangeError],
    [1.5, TypeError],
    ["5", TypeError],
    [true, TypeError],
  ] as const) {
    test(`a waitTimeoutMs of ${JSON.stringify(value)} is refused`, async () => {
      const script = new Script(stored);
      const agent = script.client().agent("t", "a");
      const options = { wait: "processed" as const, waitTimeoutMs: value as number };

      for (const call of [
        () => agent.send(1, options),
        () => agent.reply("w", 1, options),
        () => agent.erase(options),
        () => agent.regenerate(options),
      ]) {
        await expect(call()).rejects.toThrow(cls);
      }
      expect(script.requests).toHaveLength(0);
    });
  }
});

describe("the constructor", () => {
  for (const url of [
    "http://user:SENTINEL@g",
    "http://SENTINEL@g/x",
    "http://user:SENTINEL/x@g",
    "g:8080",
    "ftp://g",
    "http:g",
    "http://",
    "http:///x",
    "http://g?a=1",
    "http://g#f",
    "http://[g",
    "http://g:port",
    " http://g",
    "http://g ",
    "http:\\\\g",
    "",
  ]) {
    test(`a base URL of ${JSON.stringify(url)} is refused without quoting it`, () => {
      let failure: unknown;
      try {
        new Client(url, undefined);
      } catch (thrown) {
        failure = thrown;
      }

      expect(failure).toBeInstanceOf(RangeError);
      expect(printed(failure)).not.toContain("SENTINEL");
      expect((failure as Error).cause).toBeUndefined();
    });
  }

  for (const url of ["http://g", "https://g:8443/x/", "HTTP://[::1]:80"]) {
    test(`a base URL of ${url} is taken`, () => {
      expect(() => new Client(url, undefined)).not.toThrow();
    });
  }

  for (const options of [
    { maxRetries: -1 },
    { maxRetries: 1.5 },
    { maxRetries: Infinity },
    { timeoutMs: 0 },
    { timeoutMs: -1 },
    { timeoutMs: 1.5 },
    { timeoutMs: NaN },
    { timeoutMs: 2 ** 31 },
    { maxReconnects: -1 },
    { maxReconnects: 1.5 },
    { maxReconnects: Infinity },
  ]) {
    test(`${inspect(options)} is refused`, () => {
      expect(() => new Client("http://g", undefined, options)).toThrow(RangeError);
    });
  }

  test("a token that cannot be a header value is refused without quoting it", () => {
    expect(() => new Client("http://g", "SENTINEL\n")).toThrow(RangeError);
    expect(() => new Client("http://g", "")).toThrow(RangeError);
  });

  test.each([7, true, ["SENTINEL"], { SENTINEL: 1 }, Symbol("SENTINEL")])(
    "a token that is not a string is refused without quoting it: case %#",
    (token) => {
      let failure: unknown;
      try {
        new Client("http://g", token as unknown as string);
      } catch (thrown) {
        failure = thrown;
      }

      expect(failure).toBeInstanceOf(TypeError);
      expect((failure as Error).message).toBe("the token is a string");
    },
  );

  test("a token of null is no token, as None is to the Python SDK", async () => {
    const script = new Script(stored);
    const client = new Client("http://g", null as unknown as undefined, { fetch: script.fetch });

    await client.agent("t", "a").send(1);

    expect(script.requests[0]!.headers.has("Authorization")).toBe(false);
  });
});

describe("pagers", () => {
  const page = (values: number[], next: string, more: boolean): Step =>
    json(200, { items: values.map((seq) => ({ seq })), next, more });

  test("read until there is no more, and start over when iterated again", async () => {
    const script = new Script(page([1, 2], "c1", true), page([3], "c2", false));
    const pager = script.client().agent("t", "a").journal({ cursor: "c0", limit: 2 });
    expect(pager.cursor).toBe("c0");

    const found = await drain(pager);

    expect(found.map((item) => item.seq)).toEqual([1, 2, 3]);
    expect(pager.cursor).toBe("c2");
    script.steps = [page([4], "c3", false)];
    const pages = await drain(pager.pages());
    expect(pages.map((p) => [p.items.length, p.next, p.more])).toEqual([[1, "c3", false]]);
    expect(script.requests.map((request) => new URL(request.url).search)).toEqual([
      "?cursor=c0&limit=2",
      "?cursor=c1&limit=2",
      "?cursor=c0&limit=2",
    ]);
  });

  test("a break asks for no further page", async () => {
    const script = new Script(page([1, 2], "c1", true));

    for await (const item of script.client().agent("t", "a").outputs()) {
      expect(item.seq).toBe(1);
      break;
    }

    expect(script.requests).toHaveLength(1);
  });
});

test("no object of the client prints a token, an id or a cursor", () => {
  const client = new Script(emptyPage).client();
  const agent = client.agent("t", AGENT_ID);
  const cursor = "SENTINEL-CURSOR";
  for (const made of [
    client,
    agent,
    client.type(AGENT_ID),
    agent.outputs({ cursor }),
    agent.journal({ cursor }),
    client.type("t").dead({ cursor }),
  ]) {
    expect(printed(made)).not.toContain("SENTINEL");
  }
});
