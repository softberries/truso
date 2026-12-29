// The retry policy.
import { describe, expect, test } from "vitest";
import {
  DEFAULTS,
  eraseRequest,
  ownersRequest,
  pageRequest,
  parseError,
  regenerateRequest,
  replyRequest,
  type Request,
  RetryPolicy,
  sendRequest,
} from "../../src/core.js";
import { ApiError, TransportError, TrusoError, UnexpectedResponse } from "../../src/errors.js";

const OPTIONS = { ...DEFAULTS, baseUrl: "http://g" };

const REQUESTS: Record<string, Request> = {
  send: sendRequest("t", "a", 1, OPTIONS),
  reply: replyRequest("t", "a", "w", 1, OPTIONS),
  erase: eraseRequest("t", "a", OPTIONS),
  regenerate: regenerateRequest("t", "a", OPTIONS),
  outputs: pageRequest("outputs", "t", "a", undefined, undefined, OPTIONS),
  journal: pageRequest("journal", "t", "a", undefined, undefined, OPTIONS),
  dead: pageRequest("dead", "t", undefined, undefined, undefined, OPTIONS),
  owners: ownersRequest("t", OPTIONS),
};
const ALL = Object.keys(REQUESTS);
const REPEATABLE = ALL.filter((name) => name !== "erase" && name !== "regenerate");

const request = (name: string): Request => REQUESTS[name] as Request;

function failure(status: number, code: string, retryAfter?: string): TrusoError {
  const value = { error: { code, message: "m" }, reason: "agent", partition: 0, offset: 0 };
  const headers = new Headers(retryAfter === undefined ? {} : { "Retry-After": retryAfter });
  const body = new TextEncoder().encode(JSON.stringify(value));
  return parseError(status, headers, body, { mutating: true });
}

const html = (status: number, headers: Record<string, string> = {}): TrusoError =>
  parseError(status, new Headers(headers), new TextEncoder().encode("<html>"), { mutating: true });

const timeout = new DOMException("t", "TimeoutError");

const FAILURES: [string, TrusoError, string[]][] = [
  ["not_ready", failure(503, "not_ready"), ALL],
  ["overloaded", failure(503, "overloaded"), ALL],
  ["transport", new TransportError(new Error(), { maybeStored: true }), REPEATABLE],
  ["timeout", new TransportError(timeout, { maybeStored: true }), REPEATABLE],
  ["storage_unavailable", failure(503, "storage_unavailable"), REPEATABLE],
  ["storage_error", failure(500, "storage_error"), []],
  ["bad_request", failure(400, "bad_request"), []],
  ["unauthorized", failure(401, "unauthorized"), []],
  ["forbidden", failure(403, "forbidden"), []],
  ["not_found", failure(404, "not_found"), []],
  ["wait_not_open", failure(409, "wait_not_open"), []],
  ["payload_too_large", failure(413, "payload_too_large"), []],
  ["rejected", failure(422, "rejected"), []],
  ["unknown 503", failure(503, "brand_new"), []],
  ["unknown 429", failure(429, "brand_new"), []],
  ["not_ready under 500", failure(500, "not_ready"), []],
  ["overloaded under 400", failure(400, "overloaded"), []],
  ["storage_unavailable under 500", failure(500, "storage_unavailable"), []],
  ["html 503", html(503), REPEATABLE],
  ["html 500", html(500), []],
  ["plain", new TrusoError(), []],
];

describe("RetryPolicy", () => {
  test.each(FAILURES)("what is retried: %s", (_name, error, retried) => {
    const policy = new RetryPolicy(3, () => 0.5);

    const got = ALL.filter((op) => policy.nextDelayMs(request(op), 0, error) !== undefined);

    expect(got).toEqual(retried);
  });

  test("backoff doubles from 100 ms to 5 s with full jitter", () => {
    const error = failure(503, "not_ready");
    const ceilings = [100, 200, 400, 800, 1600, 3200, 5000, 5000, 5000];

    for (const r of [0, 0.25, 0.999]) {
      const policy = new RetryPolicy(100, () => r);
      const delays = ceilings.map((_, attempt) =>
        policy.nextDelayMs(request("send"), attempt, error),
      );

      expect(delays).toEqual(ceilings.map((ceiling) => r * ceiling));
    }
  });

  test("the backoff of a huge attempt stays at the cap", () => {
    const policy = new RetryPolicy(1e9, () => 0.5);

    expect(policy.nextDelayMs(request("send"), 100_000, failure(503, "not_ready"))).toBe(2_500);
  });

  test("without a random source the delay is below the ceiling", () => {
    const delay = new RetryPolicy(3).nextDelayMs(request("send"), 0, failure(503, "not_ready"));

    expect(delay).toBeGreaterThanOrEqual(0);
    expect(delay).toBeLessThan(100);
  });

  test.each([
    ["0", 0],
    ["1", 1_000],
    ["30", 30_000],
    ["31", 30_000],
    ["999999999999", 30_000],
    ["9".repeat(5000), 30_000],
    [undefined, undefined],
    ["", undefined],
    ["soon", undefined],
    ["-1", undefined],
    ["1.5", undefined],
    ["1, 1", undefined],
    ["nan", undefined],
    ["inf", undefined],
    ["1e999", undefined],
    ["0x1", undefined],
    ["²", undefined],
    ["Wed, 21 Oct 2026 07:28:00 GMT", undefined],
  ])("Retry-After %j", (header, honoured) => {
    const policy = new RetryPolicy(3, () => 0.5);

    const delay = policy.nextDelayMs(request("send"), 0, failure(503, "overloaded", header));

    // Without a number of seconds it is the backoff.
    expect(delay).toBe(honoured ?? 50);
  });

  test.each(["9".repeat(400), "9".repeat(5000)])("retryAfterMs is always finite", (header) => {
    const error = failure(503, "overloaded", header) as ApiError;

    expect(Number.isFinite(error.retryAfterMs)).toBe(true);
  });

  test.each([Number.NaN, -1, 1.5, Number.POSITIVE_INFINITY, "3" as unknown as number])(
    "a maxRetries of %s is refused",
    (maxRetries) => {
      expect(() => new RetryPolicy(maxRetries)).toThrow(RangeError);
    },
  );

  test("stops after maxRetries", () => {
    const policy = new RetryPolicy(3);
    const error = failure(503, "not_ready");

    const delays = [0, 1, 2, 3, 4].map((a) => policy.nextDelayMs(request("send"), a, error));

    expect(delays.map((delay) => delay !== undefined)).toEqual([true, true, true, false, false]);
  });

  test("maxRetries 0 never retries", () => {
    const policy = new RetryPolicy(0);

    for (const [, error] of FAILURES) {
      for (const name of ALL) {
        expect(policy.nextDelayMs(request(name), 0, error)).toBeUndefined();
      }
    }
  });

  test.each([502, 503, 504])("a proxy's %i is retried like a transport error", (status) => {
    const policy = new RetryPolicy(3, () => 0.5);
    const error = html(status, { "Retry-After": "7" });

    for (const name of ALL) {
      // The backoff: a proxy's header is not the gateway's.
      expect(policy.nextDelayMs(request(name), 0, error)).toBe(
        REPEATABLE.includes(name) ? 50 : undefined,
      );
    }
  });

  test.each([200, 302, 418, 500, 501, 505])(
    "no other unreadable answer is retried: %i",
    (status) => {
      const error = new UnexpectedResponse(status);

      expect(new RetryPolicy(3).nextDelayMs(request("outputs"), 0, error)).toBeUndefined();
    },
  );
});
