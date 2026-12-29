// Requests built and successful answers read by the core without I/O.
import { describe, expect, test } from "vitest";
import {
  DEFAULTS,
  eraseRequest,
  type Options,
  ownersRequest,
  pageRequest,
  parseOwners,
  parsePage,
  parseSend,
  path,
  regenerateRequest,
  replyRequest,
  type Request,
  sendRequest,
  streamRequest,
  Token,
} from "../../src/core.js";
import { StorageFailed, UnexpectedResponse } from "../../src/errors.js";
import type { SendOutcome } from "../../src/outcomes.js";

const ANONYMOUS: Options = { ...DEFAULTS, baseUrl: "http://gateway" };
const OPTIONS: Options = { ...ANONYMOUS, token: new Token("SECRET-TOKEN") };

const send = (payload: unknown = null, call = {}): Request =>
  sendRequest("counter", "a", payload, OPTIONS, call);

const bytes = (value: unknown): Uint8Array =>
  new TextEncoder().encode(typeof value === "string" ? value : JSON.stringify(value));

const answer = (status: number, value: unknown, key: string | undefined = "k", attempt = 0) =>
  parseSend(status, new Headers(), bytes(value), { key, attempt });

const text = (body: Uint8Array | undefined): string => new TextDecoder().decode(body);

function caught(run: () => unknown): Error {
  try {
    run();
  } catch (error) {
    return error as Error;
  }
  throw new Error("nothing was thrown");
}

/** What an outcome says, including what it does not print. */
const read = (outcome: SendOutcome): { [name: string]: unknown } => ({
  ...outcome,
  idempotencyKey: outcome.idempotencyKey,
  ...(outcome.kind === "accepted" ? { output: outcome.output } : {}),
});

describe("path", () => {
  test.each(["a/b", "50%", "x y", "zażółć", "q?#", "a%2Fb", "!'()*", "...", ".a"])(
    "%s is one segment",
    (agentId) => {
      const built = path("types", "counter", "agents", agentId, "journal");

      const parts = built.split("/");
      expect(parts.slice(0, 5)).toEqual(["", "v1", "types", "counter", "agents"]);
      expect(parts.slice(6)).toEqual(["journal"]);
      expect(decodeURIComponent(parts[5] ?? "")).toBe(agentId);
      expect(parts[5]).toMatch(/^([A-Za-z0-9_.~-]|%[0-9A-F]{2})+$/);
      // What `fetch` sends is what was built.
      expect(new URL(`http://gateway${built}`).pathname).toBe(built);
    },
  );

  test("segments are encoded as the Python SDK encodes them", () => {
    expect(path("!'()*", "-_.~", "a b")).toBe("/v1/%21%27%28%29%2A/-_.~/a%20b");
  });

  // A URL resolves `.` and `..`, and `%2E` too: there is no way to send either.
  test.each([".", ".."])("%s is refused", (segment) => {
    expect(() => path("types", "counter", "agents", segment)).toThrow(RangeError);
  });

  test("an empty segment is refused", () => {
    expect(() => path("types", "", "owners")).toThrow(RangeError);
  });

  test.each([undefined, null, 7, { toString: () => "SENTINEL" }, Symbol("SENTINEL")])(
    "a segment that is not a string is refused without showing it: case %#",
    (segment) => {
      const error = caught(() => path("types", "counter", "agents", segment as string));

      expect(error).toBeInstanceOf(TypeError);
      expect(error.message).toBe("an agent type, an agent id and a wait id are strings");
    },
  );

  test("a segment that is not valid Unicode is refused without showing it", () => {
    const error = caught(() => path("types", "counter", "agents", "SENTINEL\ud800"));

    expect(error).toBeInstanceOf(RangeError);
    expect(error.message).not.toContain("SENTINEL");
    expect(error.cause).toBeUndefined();
  });
});

describe("requests", () => {
  test("every route has its method, path and query", () => {
    const o = OPTIONS;
    const cases: [Request, string, string, Record<string, string>][] = [
      [send(), "POST", "/v1/types/counter/agents/a/commands", {}],
      [
        send(null, { wait: "output", waitTimeoutMs: 5 }),
        "POST",
        "/v1/types/counter/agents/a/commands",
        { wait: "output", timeout_ms: "5" },
      ],
      [replyRequest("t", "a", "w/1", 1, o), "POST", "/v1/types/t/agents/a/waits/w%2F1/reply", {}],
      [eraseRequest("t", "a", o), "POST", "/v1/types/t/agents/a/erase", {}],
      [
        regenerateRequest("t", "a", o, { generator: "g", wait: "processed" }),
        "POST",
        "/v1/types/t/agents/a/regenerate",
        { wait: "processed", generator: "g" },
      ],
      [
        pageRequest("outputs", "t", "a", undefined, undefined, o),
        "GET",
        "/v1/types/t/agents/a/outputs",
        {},
      ],
      [
        pageRequest("journal", "t", "a", "c", 2, o),
        "GET",
        "/v1/types/t/agents/a/journal",
        { cursor: "c", limit: "2" },
      ],
      [
        pageRequest("dead", "t", undefined, "", undefined, o),
        "GET",
        "/v1/types/t/dead",
        { cursor: "" },
      ],
      [ownersRequest("t", o), "GET", "/v1/types/t/owners", {}],
      [streamRequest("t", "a", undefined, o), "GET", "/v1/types/t/agents/a/outputs", {}],
      [streamRequest("t", undefined, undefined, o), "GET", "/v1/types/t/outputs", {}],
    ];

    for (const [request, method, route, query] of cases) {
      expect([request.method, request.path, request.query]).toEqual([method, route, query]);
      expect(request.mutating).toBe(method === "POST");
    }
  });

  test.each([
    ["outputs", undefined],
    ["journal", undefined],
    ["dead", "a"],
    ["owners", "a"],
  ])("there is no listing %s with agent %s", (kind, agentId) => {
    expect(() => pageRequest(kind as "dead", "t", agentId, undefined, undefined, OPTIONS)).toThrow(
      RangeError,
    );
  });

  test("a JSON payload and a bytes payload have their content types", () => {
    for (const payload of [{ a: [1, "ż"] }, [1], "text", 3, true, null]) {
      const request = send(payload);
      expect(request.headers["Content-Type"]).toBe("application/json");
      expect(JSON.parse(text(request.body))).toEqual(payload);
    }
    const raw = new Uint8Array([7, 0, 255, 7]);
    for (const payload of [
      raw.subarray(1, 3),
      raw.slice(1, 3).buffer,
      new DataView(raw.buffer, 1, 2),
      Buffer.from([0, 255]),
    ]) {
      const request = send(payload);
      expect(request.headers["Content-Type"]).toBe("application/octet-stream");
      expect(Array.from(request.body ?? [])).toEqual([0, 255]);
    }
  });

  test("the bytes sent are those of the call, whatever the caller does next", () => {
    for (const payload of [new Uint8Array([1]), Buffer.from([1])]) {
      const request = send(payload);
      payload[0] = 2;

      expect(Array.from(request.body ?? [])).toEqual([1]);
    }
  });

  test("a valid Date and bytes in shared memory are sent", () => {
    expect(text(send([new Date(0)]).body)).toBe('["1970-01-01T00:00:00.000Z"]');
    expect(Array.from(send(new Uint8Array(new SharedArrayBuffer(2))).body ?? [])).toEqual([0, 0]);
  });

  test("an undefined property is left out, as JSON.stringify does", () => {
    expect(text(send({ a: 1, b: undefined }).body)).toBe('{"a":1}');
  });

  const cycle: { [name: string]: unknown } = {};
  cycle["SENTINEL"] = cycle;

  test.each([
    ["undefined", undefined],
    ["a function", () => "SENTINEL"],
    ["a symbol", Symbol("SENTINEL")],
    ["a bigint", { SENTINEL: 1n }],
    ["a cycle", cycle],
    ["NaN", { SENTINEL: Number.NaN }],
    ["infinity", [Number.POSITIVE_INFINITY]],
    ["a nested function", { SENTINEL: () => 1 }],
    ["undefined in an array", { SENTINEL: [undefined, 1] }],
    ["a hole in an array", new Array(1)],
    ["an invalid Date", new Date(Number.NaN)],
    ["a nested invalid Date", { SENTINEL: [new Date("SENTINEL")] }],
    ["a SharedArrayBuffer", new SharedArrayBuffer(1)],
    [
      "a toJSON that throws",
      {
        toJSON() {
          throw new Error("SENTINEL");
        },
      },
    ],
  ])("non-encodable payload throws TypeError before a request: %s", (_name, payload) => {
    // Not `send`, whose default would replace `undefined`.
    for (const run of [
      () => sendRequest("t", "a", payload, OPTIONS),
      () => replyRequest("t", "a", "w", payload, OPTIONS),
    ]) {
      const error = caught(run);

      expect(error).toBeInstanceOf(TypeError);
      expect(error.message).toBe("the payload is not JSON serializable");
      expect(error.cause).toBeUndefined();
    }
  });

  test.each([new Uint8Array([1]), new ArrayBuffer(1), new DataView(new ArrayBuffer(1))])(
    "reply refuses bytes: %s",
    (body) => {
      expect(() => replyRequest("t", "a", "w", body, OPTIONS)).toThrow(TypeError);
    },
  );

  test("send and reply set a UUID v4 key and keep a given one", () => {
    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
    for (const request of [send(), replyRequest("t", "a", "w", 1, OPTIONS)]) {
      expect(request.headers["Idempotency-Key"]).toMatch(uuid);
      expect(request.keyed).toBe(true);
    }
    expect(send().headers["Idempotency-Key"]).not.toBe(send().headers["Idempotency-Key"]);

    for (const key of ["my key 1", "k".repeat(256)]) {
      expect(send(null, { idempotencyKey: key }).headers["Idempotency-Key"]).toBe(key);
    }
    const given = replyRequest("t", "a", "w", 1, OPTIONS, { idempotencyKey: "r" });
    expect(given.headers["Idempotency-Key"]).toBe("r");
  });

  test.each(["", "SENTINEL\n", "SENTINELż", " SENTINEL", "SENTINEL ".repeat(40)])(
    "a key that cannot be a header is refused without showing it: %j",
    (key) => {
      const error = caught(() => send(null, { idempotencyKey: key }));

      expect(error).toBeInstanceOf(RangeError);
      expect(error.message).not.toContain("SENTINEL");
    },
  );

  test.each([null, 7, ["SENTINEL"], Symbol("SENTINEL")])(
    "a key that is not a string is refused without showing it: case %#",
    (key) => {
      const error = caught(() => send(null, { idempotencyKey: key }));

      expect(error).toBeInstanceOf(TypeError);
      expect(error.message).toBe("an idempotency key is a string");
    },
  );

  test.each(["", "SENTINEL\n", "SENTINELż", "SENTINEL "])(
    "a token that cannot be a header is refused without showing it: %j",
    (token) => {
      const error = caught(() => new Token(token));

      expect(error).toBeInstanceOf(RangeError);
      expect(error.message).not.toContain("SENTINEL");
    },
  );

  test.each([
    [1.5, TypeError],
    [Number.NaN, TypeError],
    ["5" as unknown as number, TypeError],
    [-1, RangeError],
  ])("a waitTimeoutMs of %s is refused", (waitTimeoutMs, kind) => {
    expect(() => send(null, { waitTimeoutMs })).toThrow(kind);
  });

  test("a waiting attempt is given 30 s, the wait and 5 s, or the client's timeout if longer", () => {
    const slow: Options = { ...ANONYMOUS, timeoutMs: 7_000 };
    for (const wait of ["processed", "output"] as const) {
      expect(send(null, { wait }).timeoutMs).toBe(65_000);
      expect(send(null, { wait, waitTimeoutMs: 1_500 }).timeoutMs).toBe(36_500);
      expect(send(null, { wait, waitTimeoutMs: 120_000 }).timeoutMs).toBe(155_000);
      const built = [
        sendRequest("t", "a", 1, slow, { wait }),
        replyRequest("t", "a", "w", 1, slow, { wait }),
        eraseRequest("t", "a", slow, { wait }),
        regenerateRequest("t", "a", slow, { wait }),
      ];
      expect(built.map((request) => request.timeoutMs)).toEqual([65_000, 65_000, 65_000, 65_000]);
    }
    for (const wait of [undefined, "stored"] as const) {
      expect(send(null, { wait, waitTimeoutMs: 1_500 }).timeoutMs).toBe(30_000);
      expect(sendRequest("t", "a", 1, slow, { wait }).timeoutMs).toBe(7_000);
    }
    // A longer timeout of the client's is not cut.
    const patient: Options = { ...ANONYMOUS, timeoutMs: 100_000 };
    expect(sendRequest("t", "a", 1, patient, { wait: "output" }).timeoutMs).toBe(100_000);
    expect(eraseRequest("t", "a", patient, { wait: "processed" }).timeoutMs).toBe(100_000);
    const longer = replyRequest("t", "a", "w", 1, patient, {
      wait: "processed",
      waitTimeoutMs: 120_000,
    });
    expect(longer.timeoutMs).toBe(155_000);
    expect(ownersRequest("t", slow).timeoutMs).toBe(7_000);
    expect(pageRequest("dead", "t", undefined, undefined, undefined, slow).timeoutMs).toBe(7_000);
  });

  test("erase and regenerate carry no key and no body", () => {
    for (const request of [eraseRequest("t", "a", OPTIONS), regenerateRequest("t", "a", OPTIONS)]) {
      expect(request.headers).not.toHaveProperty("Idempotency-Key");
      expect(request.headers).not.toHaveProperty("Content-Type");
      expect(request.body).toBeUndefined();
      expect(request.mutating).toBe(true);
      expect(request.keyed).toBe(false);
    }
  });

  test("a stream request has its headers and the idle timeout", () => {
    const first = streamRequest("t", "a", undefined, OPTIONS);
    expect(first.headers["Accept"]).toBe("text/event-stream");
    expect(first.headers).not.toHaveProperty("Last-Event-ID");
    expect(first.timeoutMs).toBe(45_000);
    expect(first.mutating).toBe(false);
    for (const last of [0, 12]) {
      const resumed = streamRequest("t", "a", last, OPTIONS);
      expect(resumed.headers["Last-Event-ID"]).toBe(String(last));
    }
    // The gateway answers 400 to a resumption of a type's stream.
    expect(() => streamRequest("t", undefined, 1, OPTIONS)).toThrow(RangeError);
  });

  test("Authorization and User-Agent headers", () => {
    for (const request of [
      send(),
      ownersRequest("t", OPTIONS),
      streamRequest("t", "a", undefined, OPTIONS),
    ]) {
      expect(request.headers["Authorization"]).toBe("Bearer SECRET-TOKEN");
      expect(request.headers["User-Agent"]).toBe("truso-typescript/0.0.0");
    }
    const anonymous = ownersRequest("t", ANONYMOUS);
    expect(anonymous.headers).not.toHaveProperty("Authorization");
    expect(anonymous.headers["Accept"]).toBe("application/json");
  });

  test("the defaults of the options", () => {
    expect(DEFAULTS).toEqual({
      timeoutMs: 30_000,
      maxRetries: 3,
      maxReconnects: undefined,
      idleTimeoutMs: 45_000,
      userAgent: "truso-typescript/0.0.0",
    });
  });
});

const PLACE = { partition: 3, offset: 41 };
const OUTPUT = { agent_id: "a", codec: "json", seq: 9, payload: { v: 1 }, ...PLACE };

describe("answers", () => {
  test("202 stored", () => {
    expect(read(answer(202, { status: "stored", ...PLACE }))).toEqual({
      kind: "stored",
      idempotencyKey: "k",
      ...PLACE,
    });
  });

  test.each([undefined, 7])("202 pending with seq %s", (seq) => {
    const outcome = answer(202, { status: "pending", seq, ...PLACE });

    expect(outcome.kind).toBe("pending");
    expect(outcome.kind === "pending" && outcome.seq).toBe(seq);
    expect(outcome).toMatchObject(PLACE);
  });

  test("200 accepted without output", () => {
    const outcome = parseSend(200, new Headers(), bytes({ status: "accepted", seq: 7, ...PLACE }), {
      key: undefined,
      attempt: 0,
    });

    expect(read(outcome)).toEqual({
      kind: "accepted",
      seq: 7,
      output: undefined,
      idempotencyKey: undefined,
      ...PLACE,
    });
  });

  test("200 accepted with output", () => {
    const outcome = answer(200, { status: "accepted", seq: 7, output: OUTPUT, ...PLACE });

    expect(outcome.kind === "accepted" && outcome.output).toEqual(OUTPUT);
  });

  test.each([
    [0, false],
    [1, true],
    [3, true],
  ])("200 duplicate on attempt %i", (attempt, afterRetry) => {
    const outcome = answer(200, { status: "duplicate", ...PLACE }, "k", attempt);

    expect(read(outcome)).toEqual({
      kind: "duplicate",
      afterRetry,
      idempotencyKey: "k",
      ...PLACE,
    });
  });

  test("idempotencyKey is not enumerable, and outcomes are frozen", () => {
    const answers = [
      answer(202, { status: "stored", ...PLACE }, "SENTINEL-KEY"),
      answer(200, { status: "accepted", seq: 7, output: OUTPUT, ...PLACE }, "SENTINEL-KEY"),
      answer(200, { status: "duplicate", ...PLACE }, "SENTINEL-KEY"),
      answer(202, { status: "pending", ...PLACE }, "SENTINEL-KEY"),
    ];

    for (const outcome of answers) {
      expect(outcome.idempotencyKey).toBe("SENTINEL-KEY");
      expect(Object.keys(outcome)).not.toContain("idempotencyKey");
      expect(Object.getOwnPropertyNames(outcome)).not.toContain("idempotencyKey");
      expect(JSON.stringify(outcome)).not.toContain("SENTINEL");
      expect(Object.isFrozen(outcome)).toBe(true);
    }
  });

  test.each([
    [200, { status: "SENTINEL-new", ...PLACE }],
    [202, { status: "SENTINEL-new", ...PLACE }],
    // A status of the other HTTP status.
    [200, { status: "stored", ...PLACE }],
    [202, { status: "accepted", seq: 1, ...PLACE }],
    [200, { status: "rejected", ...PLACE }],
    [200, { ...PLACE }],
    [200, { status: ["accepted"], ...PLACE }],
    [201, { status: "stored", ...PLACE }],
    [204, ""],
    [302, ""],
    [200, {}],
    [200, []],
    [200, null],
    [200, { error: "x" }],
    [202, []],
    [202, "<html>SENTINEL</html>"],
    [200, '{"status": "SENTINEL'],
    [202, { status: "stored", partition: "3", offset: 41 }],
    [202, { status: "stored", partition: true, offset: 41 }],
    [202, { status: "stored", partition: 3.5, offset: 41 }],
    [202, { status: "stored", partition: 3 }],
    [202, { status: "pending", seq: "7", ...PLACE }],
    [200, { status: "accepted", ...PLACE }],
    [200, { status: "accepted", seq: 7, output: { agent_id: "SENTINEL" }, ...PLACE }],
    [200, { status: "accepted", seq: 7, output: "SENTINEL", ...PLACE }],
  ])("json of another shape is UnexpectedResponse: %i %j", (status, value) => {
    const error = caught(() => answer(status, value)) as UnexpectedResponse;

    expect(error).toBeInstanceOf(UnexpectedResponse);
    expect(error.status).toBe(status);
    expect(error.maybeStored).toBe(true);
    expect(error.cause).toBeUndefined();
    expect(`${error}${error.stack}${JSON.stringify(error)}`).not.toContain("SENTINEL");
  });

  const PAGE = { items: [OUTPUT], next: "n", more: false };

  test.each([PAGE, { items: [], next: "n", more: true }])("parsePage reads %j", (value) => {
    expect(parsePage(200, new Headers(), bytes(value))).toEqual(value);
  });

  test("parseOwners reads the owners", () => {
    const value = { owners: [], partitions: 4 };

    expect(parseOwners(200, new Headers(), bytes(value))).toEqual(value);
  });

  const UNREADABLE = [
    "",
    "<html>SENTINEL</html>",
    '{"items": [SENTINEL',
    '{"items": "SENTINEL", "next": "n", "more": false}',
    '{"items": ["SENTINEL"], "next": "n", "more": false}',
    '{"items": [null], "next": "n", "more": false}',
    '{"items": [], "more": false}',
    '{"items": [], "next": 1, "more": false}',
    '{"items": [], "next": "n"}',
    '["SENTINEL"]',
    "{}",
    "[]",
    "null",
    '{"error": "x"}',
    "[".repeat(100_000),
  ].map(bytes);
  // Not UTF-8.
  UNREADABLE.push(new Uint8Array([0xff, 0xfe, 0x7b, 0x7d]));

  test.each(UNREADABLE.map((body, index) => [index, body] as const))(
    "a page or the owners that cannot be read are unexpected: %i",
    (_index, body) => {
      for (const parse of [parsePage, parseOwners]) {
        const error = caught(() => parse(200, new Headers(), body)) as UnexpectedResponse;

        expect(error).toBeInstanceOf(UnexpectedResponse);
        expect([error.status, error.maybeStored]).toEqual([200, false]);
        expect(error.cause).toBeUndefined();
        expect(`${error}${error.stack}${JSON.stringify(error)}`).not.toContain("SENTINEL");
      }
    },
  );

  test("parsePage raises the error of an error status", () => {
    const body = bytes({ error: { code: "storage_error", message: "m" } });
    const error = caught(() => parsePage(500, new Headers(), body)) as StorageFailed;

    expect(error).toBeInstanceOf(StorageFailed);
    expect(error.maybeStored).toBe(false);
    expect(() => parsePage(202, new Headers(), bytes(PAGE))).toThrow(UnexpectedResponse);
  });
});
