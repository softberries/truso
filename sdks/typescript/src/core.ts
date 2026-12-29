/**
 * The part of the client that does no I/O.
 *
 * It turns a call into a {@link Request}, an HTTP answer into an outcome or an error, and decides
 * what is retried. The client only moves bytes.
 *
 * An answer is read with explicit checks of the fields that are used. No error of the JSON parser
 * is chained to an error thrown here: it quotes what it refused.
 */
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
  type TrusoError,
  Unauthorized,
  UnexpectedResponse,
  WaitNotOpen,
} from "./errors.js";
import type { Output, Owners, Wait } from "./models.js";
import {
  Accepted,
  Duplicate,
  GAP,
  type Gap,
  Pending,
  type SendOutcome,
  Stored,
} from "./outcomes.js";
import { redact } from "./redact.js";
import type { SseEvent } from "./sse.js";

// The gateway's request timeout, which storing a waiting command is given, its default wait, and
// a margin, so that it answers before the client gives up.
const STORE_MS = 30_000;
const DEFAULT_WAIT_MS = 30_000;
const MARGIN_MS = 5_000;

const BACKOFF_FIRST_MS = 100;
const BACKOFF_CAP_MS = 5_000;
const RETRY_AFTER_CAP_MS = 30_000;
// Far above any wait, and keeps a huge header from reading as infinity.
const RETRY_AFTER_READ_CAP_S = 2 ** 31;
// What something between the client and the gateway answers when it is away.
const PROXY_STATUSES = [502, 503, 504];

// What can be a header value as it is: visible ASCII, with spaces inside. `fetch` refuses some
// other values with an error that quotes them.
const HEADER_VALUE = /^[!-~]([ -~]*[!-~])?$/;
const SECONDS = /^[0-9]+$/;

const ERRORS = new Map<string, typeof ApiError>([
  ["bad_request", BadRequest],
  ["unauthorized", Unauthorized],
  ["forbidden", Forbidden],
  ["not_found", NotFound],
  ["wait_not_open", WaitNotOpen],
  ["payload_too_large", PayloadTooLarge],
  ["storage_error", StorageFailed],
  ["overloaded", Overloaded],
  ["not_ready", NotReady],
  ["storage_unavailable", StorageUnavailable],
]);

/** A bearer token, which is never printed. */
export class Token {
  #value: string;

  /**
   * Throws, without quoting it, `TypeError` for what is not a string and `RangeError` for what
   * cannot be a header value.
   */
  constructor(value: string) {
    if (typeof value !== "string") throw new TypeError("the token is a string");
    if (!HEADER_VALUE.test(value)) {
      throw new RangeError("the token must be visible ASCII, without surrounding spaces");
    }
    this.#value = value;
  }

  /** The token itself, for the `Authorization` header. */
  reveal(): string {
    return this.#value;
  }

  toString(): string {
    return "<token>";
  }
}

/** How a client calls the gateway. */
export interface Options {
  baseUrl: string;
  /** The longest an attempt of an ordinary call takes. A waiting command is given more. */
  timeoutMs: number;
  /** The longest a stream is silent, a comment being enough to break the silence. */
  idleTimeoutMs: number;
  maxRetries: number;
  /** Of a stream; `undefined` for no limit. */
  maxReconnects: number | undefined;
  userAgent: string;
  token?: Token | undefined;
}

/** The options a client has unless it is given others. */
export const DEFAULTS: Readonly<Omit<Options, "baseUrl" | "token">> = Object.freeze({
  timeoutMs: 30_000,
  idleTimeoutMs: 45_000,
  maxRetries: 3,
  maxReconnects: undefined,
  userAgent: "truso-typescript/0.0.0",
});

/** One HTTP request, to be sent as it is, and again on a retry. */
export interface Request {
  method: string;
  /** Below the base URL, already percent-encoded. */
  path: string;
  query: Record<string, string>;
  headers: Record<string, string>;
  body: Uint8Array | undefined;
  /** As {@link Options.timeoutMs}; of a stream, the longest silence. */
  timeoutMs: number;
  /** Whether it may store a command or an order. */
  mutating: boolean;
  /** Whether it has an `Idempotency-Key`, so that a repeat is not applied twice. */
  keyed: boolean;
}

/** It holds the token, the payload and ids, so they are read by name and never printed. */
class BuiltRequest implements Request {
  #request: Request;

  constructor(request: Request) {
    this.#request = request;
  }

  get method(): string {
    return this.#request.method;
  }
  get path(): string {
    return this.#request.path;
  }
  get query(): Record<string, string> {
    return this.#request.query;
  }
  get headers(): Record<string, string> {
    return this.#request.headers;
  }
  get body(): Uint8Array | undefined {
    return this.#request.body;
  }
  get timeoutMs(): number {
    return this.#request.timeoutMs;
  }
  get mutating(): boolean {
    return this.#request.mutating;
  }
  get keyed(): boolean {
    return this.#request.keyed;
  }

  toString(): string {
    return `Request(method=${this.method}, <redacted>)`;
  }
}

function encodeSegment(segment: string): string {
  // Untyped code: `undefined` would address an agent of that name.
  if (typeof segment !== "string") {
    throw new TypeError("an agent type, an agent id and a wait id are strings");
  }
  if (segment === "") {
    throw new RangeError("an agent type, an agent id and a wait id may not be empty");
  }
  // A URL resolves these away, and resolves `%2E` as it does `.`, so they cannot be sent.
  if (segment === "." || segment === "..") {
    throw new RangeError("an agent type, an agent id and a wait id may not be `.` or `..`");
  }
  let encoded: string;
  try {
    encoded = encodeURIComponent(segment);
  } catch {
    throw new RangeError("a path segment is not valid Unicode");
  }
  // What `encodeURIComponent` leaves alone and the Python SDK does not.
  return encoded.replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

/** `/v1/` and the segments, each percent-encoded so that it stays one segment. */
export function path(...segments: string[]): string {
  return `/v1/${segments.map(encodeSegment).join("/")}`;
}

function headersOf(options: Options, accept = "application/json"): Record<string, string> {
  const headers: Record<string, string> = { Accept: accept, "User-Agent": options.userAgent };
  if (options.token !== undefined) headers["Authorization"] = `Bearer ${options.token.reveal()}`;
  return headers;
}

function isBytes(value: unknown): value is ArrayBuffer | ArrayBufferView {
  // Not `instanceof ArrayBuffer`, which fails for one of another realm.
  return (
    ArrayBuffer.isView(value) || Object.prototype.toString.call(value) === "[object ArrayBuffer]"
  );
}

/** A copy, so that a retry sends what the call was given. */
function copyOf(value: ArrayBuffer | ArrayBufferView): Uint8Array {
  const view = ArrayBuffer.isView(value)
    ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    : new Uint8Array(value);
  return new Uint8Array(view);
}

const tagOf = (value: unknown): string => Object.prototype.toString.call(value);

/**
 * Refuses functions, symbols, numbers that are not finite, `undefined` or a hole in an array, and
 * an invalid `Date`. Still dropped without an error: object properties that are `undefined`, and
 * what `JSON.stringify` does not read, such as the entries of a `Map` or a `Set`. Two more are
 * sent as something else without an error: a boxed number that is not finite, such as
 * `new Number(NaN)`, as `null`, and a `SharedArrayBuffer` inside a JSON payload as `{}`.
 */
function strict(this: unknown, key: string, value: unknown): unknown {
  // Before `toJSON`, which turns an invalid date into `null`.
  const given = (this as JsonObject)[key];
  if (
    typeof value === "function" ||
    typeof value === "symbol" ||
    (typeof value === "number" && !Number.isFinite(value)) ||
    (value === undefined && Array.isArray(this)) ||
    (tagOf(given) === "[object Date]" && Number.isNaN((given as Date).getTime()))
  ) {
    throw new TypeError();
  }
  return value;
}

function encodeJson(payload: unknown): Uint8Array {
  let text: string | undefined;
  try {
    // `JSON.stringify` would send a bare `SharedArrayBuffer` as `{}`.
    if (tagOf(payload) !== "[object SharedArrayBuffer]") text = JSON.stringify(payload, strict);
  } catch {
    // The error would quote the payload's keys.
    text = undefined;
  }
  if (text === undefined) throw new TypeError("the payload is not JSON serializable");
  return new TextEncoder().encode(text);
}

/** How a command or an order is waited for. */
export interface WaitParams {
  wait?: Wait | undefined;
  /** How long the gateway waits, if `wait` is not `stored`: its `timeout_ms`. */
  waitTimeoutMs?: number | undefined;
}

/** Of `send` and `reply`. */
export interface KeyedParams extends WaitParams {
  idempotencyKey?: string | undefined;
}

/** Of `regenerate`. */
export interface RegenerateParams extends WaitParams {
  generator?: string | undefined;
}

interface Command {
  segments: string[];
  body?: Uint8Array;
  contentType?: string;
  key?: string;
  generator?: string | undefined;
}

function commandRequest(command: Command, params: WaitParams, options: Options): Request {
  const { wait, waitTimeoutMs } = params;
  const query: Record<string, string> = {};
  if (wait !== undefined) query["wait"] = wait;
  if (waitTimeoutMs !== undefined) {
    if (!Number.isInteger(waitTimeoutMs)) throw new TypeError("waitTimeoutMs is an integer");
    if (waitTimeoutMs < 0) throw new RangeError("waitTimeoutMs may not be negative");
    query["timeout_ms"] = String(waitTimeoutMs);
  }
  if (command.generator !== undefined) query["generator"] = command.generator;
  const headers = headersOf(options);
  if (command.contentType !== undefined) headers["Content-Type"] = command.contentType;
  if (command.key !== undefined) headers["Idempotency-Key"] = command.key;
  let { timeoutMs } = options;
  if (wait !== undefined && wait !== "stored") {
    const waited = STORE_MS + (waitTimeoutMs ?? DEFAULT_WAIT_MS) + MARGIN_MS;
    timeoutMs = Math.max(timeoutMs, waited);
  }
  return new BuiltRequest({
    method: "POST",
    path: path(...command.segments),
    query,
    headers,
    body: command.body,
    timeoutMs,
    mutating: true,
    keyed: command.key !== undefined,
  });
}

function keyOf(given: string | undefined): string {
  if (given === undefined) return crypto.randomUUID();
  if (typeof given !== "string") throw new TypeError("an idempotency key is a string");
  if (given.length > 256 || !HEADER_VALUE.test(given)) {
    throw new RangeError(
      "an idempotency key is 1 to 256 visible ASCII characters, with spaces only inside",
    );
  }
  return given;
}

/** `sendCommand`. Bytes are sent as they are, anything else as JSON. */
export function sendRequest(
  type: string,
  id: string,
  payload: unknown,
  options: Options,
  params: KeyedParams = {},
): Request {
  const bytes = isBytes(payload);
  return commandRequest(
    {
      segments: ["types", type, "agents", id, "commands"],
      body: bytes ? copyOf(payload) : encodeJson(payload),
      contentType: bytes ? "application/octet-stream" : "application/json",
      key: keyOf(params.idempotencyKey),
    },
    params,
    options,
  );
}

/** `reply`. The body is JSON; bytes are refused with `TypeError`. */
export function replyRequest(
  type: string,
  id: string,
  waitId: string,
  body: unknown,
  options: Options,
  params: KeyedParams = {},
): Request {
  if (isBytes(body)) throw new TypeError("a reply is JSON, not bytes");
  return commandRequest(
    {
      segments: ["types", type, "agents", id, "waits", waitId, "reply"],
      body: encodeJson(body),
      contentType: "application/json",
      key: keyOf(params.idempotencyKey),
    },
    params,
    options,
  );
}

/** `erase`, which takes no body and no key. */
export function eraseRequest(
  type: string,
  id: string,
  options: Options,
  params: WaitParams = {},
): Request {
  return commandRequest({ segments: ["types", type, "agents", id, "erase"] }, params, options);
}

/** `regenerate`, which takes no body and no key. */
export function regenerateRequest(
  type: string,
  id: string,
  options: Options,
  params: RegenerateParams = {},
): Request {
  return commandRequest(
    { segments: ["types", type, "agents", id, "regenerate"], generator: params.generator },
    params,
    options,
  );
}

function getRequest(
  segments: string[],
  options: Options,
  query: Record<string, string> = {},
): Request {
  return new BuiltRequest({
    method: "GET",
    path: path(...segments),
    query,
    headers: headersOf(options),
    body: undefined,
    timeoutMs: options.timeoutMs,
    mutating: false,
    keyed: false,
  });
}

/**
 * `url` without a trailing slash, if requests can be made below it. Throws `RangeError`, which
 * does not quote it: it may hold a password.
 */
export function baseUrl(url: string): string {
  // Anywhere: with an unencoded `/` in a password the `@` is not in the host part.
  if (url.includes("@")) {
    throw new RangeError("the base URL may not hold a user or a password: pass a token");
  }
  // `URL` reads `http:host`, backslashes and surrounding spaces as what was probably meant.
  let usable = /^https?:\/\/[^/]/i.test(url) && !/[\s\x00-\x1f\x7f\\?#]/.test(url);
  if (usable) {
    try {
      new URL(url);
    } catch {
      // Its error quotes the URL.
      usable = false;
    }
  }
  if (!usable) {
    throw new RangeError("the base URL is http:// or https://, a host, and at most a path");
  }
  return url.replace(/\/+$/, "");
}

/** `GET /readyz`, which needs no token. */
export function readyRequest(options: Options): Request {
  return new BuiltRequest({
    method: "GET",
    path: "/readyz",
    query: {},
    headers: { "User-Agent": options.userAgent },
    body: undefined,
    timeoutMs: options.timeoutMs,
    mutating: false,
    keyed: false,
  });
}

/**
 * Marks `failure` as `maybeStored` if an `earlier` attempt of its call was. Returns whether any
 * attempt up to this one was.
 */
export function carryMaybeStored(failure: TrusoError, earlier: boolean): boolean {
  failure.maybeStored ||= earlier;
  return failure.maybeStored;
}

/** A page of `outputs` or `journal` of an agent, or of `dead` of a type. */
export function pageRequest(
  kind: "outputs" | "journal" | "dead",
  type: string,
  id: string | undefined,
  cursor: string | undefined,
  limit: number | undefined,
  options: Options,
): Request {
  let segments: string[];
  if ((kind === "outputs" || kind === "journal") && id !== undefined) {
    segments = ["types", type, "agents", id, kind];
  } else if (kind === "dead" && id === undefined) {
    segments = ["types", type, kind];
  } else {
    throw new RangeError("outputs and journal are of an agent, dead is of an agent type");
  }
  const query: Record<string, string> = {};
  if (cursor !== undefined) query["cursor"] = cursor;
  if (limit !== undefined) query["limit"] = String(limit);
  return getRequest(segments, options, query);
}

/** `owners`. */
export function ownersRequest(type: string, options: Options): Request {
  return getRequest(["types", type, "owners"], options);
}

/**
 * The output stream of an agent, or with no `id` of a whole type. A type's stream has no event
 * ids, so it cannot be resumed.
 */
export function streamRequest(
  type: string,
  id: string | undefined,
  lastEventId: number | undefined,
  options: Options,
): Request {
  if (id === undefined && lastEventId !== undefined) {
    throw new RangeError("the stream of an agent type cannot be resumed");
  }
  const segments = id === undefined ? ["types", type] : ["types", type, "agents", id];
  const headers = headersOf(options, "text/event-stream");
  if (lastEventId !== undefined) headers["Last-Event-ID"] = String(lastEventId);
  return new BuiltRequest({
    method: "GET",
    path: path(...segments, "outputs"),
    query: {},
    headers,
    body: undefined,
    timeoutMs: options.idleTimeoutMs,
    mutating: false,
    keyed: false,
  });
}

type JsonObject = { [name: string]: unknown };

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The body as a JSON object, or `undefined`. */
function objectOf(body: Uint8Array): JsonObject | undefined {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
  } catch {
    return undefined;
  }
  return isObject(value) ? value : undefined;
}

const isInt = (value: unknown): value is number => Number.isInteger(value);

/** `Retry-After` in milliseconds. A date is not read: there is no clock here. */
function retryAfterMs(headers: Headers): number | undefined {
  const seconds = headers.get("Retry-After")?.trim();
  if (seconds === undefined || !SECONDS.test(seconds)) return undefined;
  return Math.min(Number(seconds), RETRY_AFTER_READ_CAP_S) * 1000;
}

function unexpected(status: number, mutating: boolean): UnexpectedResponse {
  // Only a 4xx says that nothing was done.
  return new UnexpectedResponse(status, {
    maybeStored: mutating && !(status >= 400 && status < 500),
  });
}

/** The error of an answer that is not a success. */
export function parseError(
  status: number,
  headers: Headers,
  body: Uint8Array,
  opts: { mutating: boolean },
): TrusoError {
  const value = status >= 400 ? objectOf(body) : undefined;
  const error = value?.["error"];
  if (value === undefined || !isObject(error)) return unexpected(status, opts.mutating);
  const { code, message } = error;
  if (typeof code !== "string" || typeof message !== "string") {
    return unexpected(status, opts.mutating);
  }

  // These two are answered before anything is sent to storage.
  const nothingStored = status === 503 && (code === "overloaded" || code === "not_ready");
  const init = {
    retryAfterMs: retryAfterMs(headers),
    maybeStored: opts.mutating && status >= 500 && !nothingStored,
  };
  if (code === "rejected") {
    const { reason, partition, offset } = value;
    if (typeof reason !== "string" || !isInt(partition) || !isInt(offset)) {
      return unexpected(status, opts.mutating);
    }
    return new Rejected(status, code, message, { ...init, reason, partition, offset });
  }
  const cls = ERRORS.get(code) ?? ApiError;
  return new cls(status, code, message, init);
}

function isOutput(value: unknown): value is Output {
  return (
    isObject(value) &&
    typeof value["agent_id"] === "string" &&
    typeof value["codec"] === "string" &&
    isInt(value["partition"]) &&
    isInt(value["offset"]) &&
    isInt(value["seq"])
  );
}

/** The outcome of a 200 or 202, or `undefined` if it cannot be read. */
function outcomeOf(
  status: number,
  value: JsonObject,
  key: string | undefined,
  attempt: number,
): SendOutcome | undefined {
  const { partition, offset } = value;
  if (!isInt(partition) || !isInt(offset)) return undefined;
  const seq = value["seq"] ?? undefined;
  if (seq !== undefined && !isInt(seq)) return undefined;
  const kind = value["status"];
  if (status === 202 && kind === "stored") return new Stored(partition, offset, key);
  if (status === 202 && kind === "pending") return new Pending(partition, offset, key, seq);
  if (status === 200 && kind === "duplicate") {
    return new Duplicate(partition, offset, key, attempt > 0);
  }
  if (status === 200 && kind === "accepted" && seq !== undefined) {
    const output = value["output"] ?? undefined;
    if (output !== undefined && !isOutput(output)) return undefined;
    return new Accepted(partition, offset, key, seq, output && redact(output, "Output"));
  }
  return undefined;
}

/**
 * The outcome of `send`, `reply`, `erase` or `regenerate`. `attempt` counts from 0. Throws an
 * {@link ApiError} or {@link UnexpectedResponse}.
 */
export function parseSend(
  status: number,
  headers: Headers,
  body: Uint8Array,
  opts: { key: string | undefined; attempt: number },
): SendOutcome {
  if (status === 200 || status === 202) {
    const value = objectOf(body);
    const outcome =
      value === undefined ? undefined : outcomeOf(status, value, opts.key, opts.attempt);
    if (outcome === undefined) throw unexpected(status, true);
    // Not returned from `freeze`, whose type drops the private fields.
    Object.freeze(outcome);
    return outcome;
  }
  const error = parseError(status, headers, body, { mutating: true });
  if (error instanceof WaitNotOpen && opts.attempt > 0) {
    throw new WaitNotOpen(error.status, error.code, error.gatewayMessage, {
      retryAfterMs: error.retryAfterMs,
      maybeStored: error.maybeStored,
      afterRetry: true,
    });
  }
  throw error;
}

/** The object of a 200; throws the error of any other answer. */
function readObject(status: number, headers: Headers, body: Uint8Array): JsonObject {
  if (status !== 200) throw parseError(status, headers, body, { mutating: false });
  const value = objectOf(body);
  if (value === undefined) throw unexpected(status, false);
  return value;
}

/** One page of a listing. Printing in Node is cut; `JSON.stringify` and a browser console are not. */
export interface Page<T> {
  items: T[];
  /** The cursor to read on from. */
  next: string | undefined;
  /** Whether there may be more to read now. */
  more: boolean;
}

/**
 * A page of outputs, journal records or dead letters. The items are checked to be objects. Printing
 * the page or an item in Node is cut; `JSON.stringify` and a browser console are not.
 */
export function parsePage<T>(status: number, headers: Headers, body: Uint8Array): Page<T> {
  const { items, next, more } = readObject(status, headers, body);
  if (
    !Array.isArray(items) ||
    !items.every(isObject) ||
    typeof next !== "string" ||
    typeof more !== "boolean"
  ) {
    throw unexpected(status, false);
  }
  return redact({ items: items as T[], next, more }, "Page", "Item");
}

/** As {@link parsePage}, for a page of outputs whose every item has to be one. */
export function parseOutputsPage(status: number, headers: Headers, body: Uint8Array): Page<Output> {
  const page = parsePage<Output>(status, headers, body);
  // Skipped or passed on, an item that is not an output would break the order.
  if (!page.items.every(isOutput)) throw unexpected(status, false);
  return page;
}

/** The gateway, or something in between, ended a stream. */
export class StreamEnded extends Error {
  static {
    Object.defineProperty(this.prototype, "name", { value: "StreamEnded" });
  }
}

/** Whether an answer is the stream that was asked for. */
export function isEventStream(status: number, headers: Headers): boolean {
  const essence = headers.get("Content-Type")?.split(";", 1)[0]?.trim().toLowerCase();
  return status === 200 && essence === "text/event-stream";
}

/**
 * What an event of an output stream says; `undefined` for a kind not known here. Throws
 * {@link UnexpectedResponse} for an output that cannot be read.
 */
export function parseEvent(event: SseEvent): Output | Gap | undefined {
  if (event.event === "gap") return GAP;
  if (event.event !== "output") return undefined;
  const value = objectOf(new TextEncoder().encode(event.data));
  // Skipped, it would be missing without a word.
  if (!isOutput(value)) throw unexpected(200, false);
  return redact(value, "Output");
}

/** The answer of `owners`. Printing in Node is cut; `JSON.stringify` and a browser console are not. */
export function parseOwners(status: number, headers: Headers, body: Uint8Array): Owners {
  const { owners, partitions } = readObject(status, headers, body);
  if (!Array.isArray(owners) || !owners.every(isObject) || !isInt(partitions)) {
    throw unexpected(status, false);
  }
  return redact({ owners: owners as Owners["owners"], partitions }, "Owners", "Owner");
}

/** What is retried, and after how long. */
export class RetryPolicy {
  readonly #maxRetries: number;
  readonly #random: () => number;

  /** Throws `RangeError` if `maxRetries` is not a non-negative integer. */
  constructor(maxRetries: number, random: () => number = Math.random) {
    if (!Number.isInteger(maxRetries) || maxRetries < 0) {
      throw new RangeError("maxRetries is a non-negative integer");
    }
    this.#maxRetries = maxRetries;
    this.#random = random;
  }

  /**
   * Milliseconds to wait before the next attempt, or `undefined` not to retry. `attempt` is that
   * of the attempt that failed, from 0.
   */
  nextDelayMs(request: Request, attempt: number, failure: TrusoError): number | undefined {
    if (attempt >= this.#maxRetries) return undefined;
    // A repeat of a read, or of a command with a key, does no harm.
    const repeatable = !request.mutating || request.keyed;
    let retryAfter: number | undefined;
    if ((failure instanceof Overloaded || failure instanceof NotReady) && failure.status === 503) {
      retryAfter = failure.retryAfterMs;
    } else if (repeatable && failure instanceof StorageUnavailable && failure.status === 503) {
      retryAfter = failure.retryAfterMs;
    } else if (
      !repeatable ||
      !(
        failure instanceof TransportError ||
        (failure instanceof UnexpectedResponse && PROXY_STATUSES.includes(failure.status))
      )
    ) {
      return undefined;
    }
    if (retryAfter !== undefined) return Math.min(retryAfter, RETRY_AFTER_CAP_MS);
    // The exponent is bounded: the cap is reached long before.
    const ceiling = Math.min(BACKOFF_CAP_MS, BACKOFF_FIRST_MS * 2 ** Math.min(attempt, 16));
    return this.#random() * ceiling;
  }
}
