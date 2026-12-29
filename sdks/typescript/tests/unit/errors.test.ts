// Error answers read by the core without I/O, and what the SDK's objects print.
import { inspect, type InspectOptions } from "node:util";
import { describe, expect, test } from "vitest";
import { DEFAULTS, parseError, parseSend, sendRequest, Token } from "../../src/core.js";
import {
  ApiError,
  BadRequest,
  Forbidden,
  NotFound,
  NotReady,
  Overloaded,
  PayloadTooLarge,
  Rejected,
  StorageFailed,
  StorageUnavailable,
  TransportError,
  TrusoError,
  Unauthorized,
  UnexpectedResponse,
  WaitNotOpen,
} from "../../src/errors.js";

const CODES = [
  ["bad_request", 400, BadRequest],
  ["unauthorized", 401, Unauthorized],
  ["forbidden", 403, Forbidden],
  ["not_found", 404, NotFound],
  ["wait_not_open", 409, WaitNotOpen],
  ["payload_too_large", 413, PayloadTooLarge],
  ["rejected", 422, Rejected],
  ["storage_error", 500, StorageFailed],
  ["overloaded", 503, Overloaded],
  ["not_ready", 503, NotReady],
  ["storage_unavailable", 503, StorageUnavailable],
] as const;

const encode = (value: string): Uint8Array => new TextEncoder().encode(value);

function envelope(code: string, message = "m", extra: object = {}): Uint8Array {
  const value = { error: { code, message } };
  const place =
    code === "rejected" || code === "wait_not_open"
      ? { status: "rejected", reason: "agent", partition: 2, offset: 5 }
      : {};
  return encode(JSON.stringify({ ...value, ...place, ...extra }));
}

const parse = (status: number, body: Uint8Array, mutating = true): TrusoError =>
  parseError(status, new Headers(), body, { mutating });

function thrown(status: number, body: Uint8Array, attempt = 0): TrusoError {
  try {
    parseSend(status, new Headers(), body, { key: "k", attempt });
  } catch (error) {
    return error as TrusoError;
  }
  throw new Error("nothing was thrown");
}

const INSPECT: InspectOptions[] = [{}, { depth: 10 }, { depth: 10, showHidden: true }];

/** Everything an object prints. */
const shown = (value: unknown): string =>
  [
    String(value),
    `${value}`,
    JSON.stringify(value) ?? "",
    ...INSPECT.map((options) => inspect(value, options)),
    value instanceof Error ? `${value.message}${value.stack}${inspect(value.cause)}` : "",
  ].join("\n");

describe("error answers", () => {
  test.each(CODES)("%s is its class", (code, status, cls) => {
    const headers = new Headers({ "Retry-After": "1" });
    const error = parseError(status, headers, envelope(code, "why"), { mutating: true });

    expect(Object.getPrototypeOf(error)).toBe(cls.prototype);
    expect(error).toBeInstanceOf(ApiError);
    expect(error).toBeInstanceOf(TrusoError);
    expect(error).toBeInstanceOf(Error);
    expect(error.name).toBe(cls.name);
    expect(error).toMatchObject({ status, code, gatewayMessage: "why", retryAfterMs: 1_000 });
    expect(parse(status, envelope(code))).toMatchObject({ retryAfterMs: undefined });
  });

  test("Retry-After is read whatever the header's case", () => {
    for (const name of ["retry-after", "Retry-After", "RETRY-AFTER"]) {
      const headers = new Headers({ [name]: " 2 " });
      const error = parseError(503, headers, envelope("overloaded"), { mutating: false });

      expect(error).toMatchObject({ retryAfterMs: 2_000 });
    }
  });

  test.each([
    [0, false],
    [1, true],
    [2, true],
  ])("409 on attempt %i is WaitNotOpen with afterRetry", (attempt, afterRetry) => {
    const error = thrown(409, envelope("wait_not_open"), attempt);

    expect(error).toBeInstanceOf(WaitNotOpen);
    expect(error).toMatchObject({ status: 409, afterRetry, maybeStored: false });
  });

  test("422 is Rejected with its reason and place", () => {
    const error = thrown(422, envelope("rejected"));

    expect(error).toBeInstanceOf(Rejected);
    expect(error).toMatchObject({
      status: 422,
      reason: "agent",
      partition: 2,
      offset: 5,
      maybeStored: false,
    });
  });

  test.each(
    CODES.flatMap(([code, status]) => [true, false].map((m) => [code, status, m] as const)),
  )(
    "maybeStored only on mutating ambiguous failures: %s %i mutating=%s",
    (code, status, mutating) => {
      const ambiguous = code === "storage_error" || code === "storage_unavailable";

      expect(parse(status, envelope(code), mutating)).toMatchObject({
        maybeStored: mutating && ambiguous,
      });
    },
  );

  test.each([
    [400, false],
    [429, false],
    [500, true],
    [503, true],
  ])("a code this version does not know is a plain ApiError: %i", (status, maybe) => {
    for (const mutating of [true, false]) {
      const error = parse(status, envelope("brand_new_code"), mutating);

      expect(Object.getPrototypeOf(error)).toBe(ApiError.prototype);
      expect(error.name).toBe("ApiError");
      expect(error).toMatchObject({
        status,
        code: "brand_new_code",
        maybeStored: maybe && mutating,
      });
    }
  });

  test.each(["toString", "__proto__", "constructor"])("the code %s is unknown too", (code) => {
    expect(Object.getPrototypeOf(parse(400, envelope(code)))).toBe(ApiError.prototype);
  });

  test("a code under another status keeps the status rule", () => {
    const error = parse(500, envelope("overloaded"));

    expect(error).toBeInstanceOf(Overloaded);
    expect(error).toMatchObject({ maybeStored: true });
  });

  const UNREADABLE: [number, string | Uint8Array][] = [
    [502, "<html>SENTINEL Bad Gateway</html>"],
    [502, ""],
    [500, '{"error": {"code": "SENTINEL'],
    [400, "SENTINEL"],
    [400, '["SENTINEL"]'],
    [400, "{}"],
    [400, "[]"],
    [400, "null"],
    [400, '{"error": "SENTINEL"}'],
    [400, '{"error": "x"}'],
    [400, '{"error": null}'],
    [400, '{"error": ["SENTINEL"]}'],
    [400, '{"error": {"code": 7, "message": "SENTINEL"}}'],
    [400, '{"error": {"code": "SENTINEL"}}'],
    [503, new Uint8Array([0xff, 0xfe, 0x53])],
    [500, "[".repeat(100_000)],
    [422, '{"error": {"code": "rejected", "message": "SENTINEL"}}'],
    [
      422,
      '{"error": {"code": "rejected", "message": "m"}, "reason": "SENTINEL", "partition": "1", "offset": 2}',
    ],
    [200, envelope("bad_request", "SENTINEL")],
  ];

  test.each(UNREADABLE.map(([status, body], index) => [index, status, body] as const))(
    "an answer that is not the gateway's is UnexpectedResponse: case %i, %i",
    (_index, status, raw) => {
      const body = typeof raw === "string" ? encode(raw) : raw;
      for (const mutating of [true, false]) {
        const error = parse(status, body, mutating);

        expect(error).toBeInstanceOf(UnexpectedResponse);
        expect(error).toMatchObject({
          status,
          maybeStored: mutating && !(status >= 400 && status < 500),
        });
        expect(error.cause).toBeUndefined();
        expect(shown(error)).not.toContain("SENTINEL");
      }
    },
  );

  test.each([true, false])(
    "a TransportError keeps the kind of its cause and nothing else: %s",
    (maybeStored) => {
      const cause = Object.assign(new TypeError("SENTINEL-URL", { cause: "SENTINEL-HOST" }), {
        request: "SENTINEL-TOKEN",
      });
      const error = new TransportError(cause, { maybeStored });

      expect(error.maybeStored).toBe(maybeStored);
      expect(error.causeType).toBe("TypeError");
      expect(error.message).toContain("TypeError");
      expect(error.cause).toBeUndefined();
      expect(shown(error)).not.toContain("SENTINEL");
    },
  );

  test.each([
    [new DOMException("SENTINEL", "TimeoutError"), "TimeoutError"],
    [Object.assign(new Error(), { name: "SENTINEL-NAME" }), "Error"],
    ["SENTINEL", "string"],
    [undefined, "undefined"],
  ])("the causeType of %s is %s", (cause, causeType) => {
    expect(new TransportError(cause, { maybeStored: false }).causeType).toBe(causeType);
  });

  test("an error shows its class, status and code", () => {
    const error = parse(404, envelope("not_found"));

    expect(String(error)).toBe("NotFound: status 404, code not_found");
    expect(String(parse(502, encode("")))).toBe("UnexpectedResponse: status 502");
  });

  test("an idempotencyKey can be set on any error, and is printed by none", () => {
    const errors: TrusoError[] = [
      ...CODES.map(([code, status]) => parse(status, envelope(code))),
      new TransportError(new Error(), { maybeStored: true }),
      new UnexpectedResponse(502),
      new TrusoError(),
    ];

    for (const error of errors) {
      expect(error.idempotencyKey).toBeUndefined();
      error.idempotencyKey = "SENTINEL-KEY";

      expect(error.idempotencyKey).toBe("SENTINEL-KEY");
      expect(Object.getOwnPropertyNames(error)).not.toContain("idempotencyKey");
      expect(shown(error)).not.toContain("SENTINEL");
    }
  });

  test("every class has maybeStored, false unless it is said", () => {
    const place = { reason: "r", partition: 0, offset: 0 };
    const classes: ((init: { maybeStored: boolean } | undefined) => TrusoError)[] = [
      ...[ApiError, ...CODES.map(([, , cls]) => cls)].map(
        (cls) => (init: { maybeStored: boolean } | undefined) =>
          new cls(400, "c", "m", { ...place, ...init }),
      ),
      (init) => new UnexpectedResponse(502, init),
      (init) => new TransportError(new Error(), init ?? { maybeStored: false }),
    ];

    for (const make of classes) {
      expect(make(undefined).maybeStored).toBe(false);
      expect(make({ maybeStored: true }).maybeStored).toBe(true);
    }
    expect(new TrusoError().maybeStored).toBe(false);
  });

  const SENTINELS = "SENTINEL-SECRET";
  const init = { retryAfterMs: 1_500, maybeStored: true };

  /** One of every class, with a sentinel in all that comes from a request or an answer. */
  const full = (): TrusoError[] => [
    ...[ApiError, BadRequest, Unauthorized, Forbidden, NotFound].map(
      (cls) => new cls(400, SENTINELS, SENTINELS, init),
    ),
    ...[PayloadTooLarge, StorageFailed, Overloaded, NotReady, StorageUnavailable].map(
      (cls) => new cls(503, SENTINELS, SENTINELS, init),
    ),
    new WaitNotOpen(409, SENTINELS, SENTINELS, { ...init, afterRetry: true }),
    new Rejected(422, SENTINELS, SENTINELS, {
      ...init,
      reason: SENTINELS,
      partition: 2,
      offset: 3,
    }),
    new TransportError(new Error(SENTINELS), { maybeStored: true }),
    new UnexpectedResponse(502, { maybeStored: true }),
    new TrusoError(),
  ];

  test.each([
    ["itself", (error: TrusoError): unknown => error],
    ["a spread", (error: TrusoError): unknown => ({ ...error })],
    ["Object.assign", (error: TrusoError): unknown => Object.assign({}, error)],
    ["structuredClone", (error: TrusoError): unknown => structuredClone(error)],
  ])("no error shows what it holds, nor does %s of it", (_, copy) => {
    for (const error of full()) {
      error.idempotencyKey = SENTINELS;

      expect(error.idempotencyKey).toBe(SENTINELS);
      expect(shown(copy(error))).not.toContain("SENTINEL");
      expect(shown(error)).not.toContain("SENTINEL");
    }
  });

  test("no error's message, toString, JSON.stringify or inspect holds token, key, payload or body", () => {
    const token = new Token("SENTINEL-TOKEN");
    const options = { ...DEFAULTS, baseUrl: "http://g", token };
    const request = sendRequest("SENTINEL-TYPE", "SENTINEL-ID", "SENTINEL-PAYLOAD", options, {
      idempotencyKey: "SENTINEL-KEY",
      wait: "output",
    });
    const failures: TrusoError[] = [
      new TransportError(new Error("SENTINEL-TOKEN"), { maybeStored: request.mutating }),
      parse(502, encode("SENTINEL-BODY")),
    ];
    for (const [code, status] of [...CODES, ["SENTINEL-CODE", 400] as const]) {
      const extra = { extra: "SENTINEL-EXTRA", reason: "SENTINEL-REASON" };
      failures.push(parse(status, envelope(code, "SENTINEL-MESSAGE", extra)));
    }
    const outcome = parseSend(
      200,
      new Headers(),
      encode(
        JSON.stringify({
          status: "accepted",
          seq: 1,
          partition: 0,
          offset: 0,
          output: {
            agent_id: "SENTINEL-ID",
            codec: "json",
            partition: 0,
            offset: 0,
            seq: 1,
            payload: "SENTINEL-PAYLOAD",
          },
        }),
      ),
      { key: "SENTINEL-KEY", attempt: 0 },
    );

    for (const value of [...failures, request, token, options, outcome]) {
      expect(shown(value)).not.toContain("SENTINEL");
    }
    expect(String(request)).toBe("Request(method=POST, <redacted>)");
    expect(String(token)).toBe("<token>");
  });
});
