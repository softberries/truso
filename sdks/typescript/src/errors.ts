/**
 * What a call fails with.
 *
 * No error prints anything that came from a request or from the body of an answer: `message`,
 * `stack`, `JSON.stringify` and `util.inspect` hold the class, the status and a code the gateway
 * could have sent. The rest is read from the properties by name.
 *
 * `maybeStored` is true if the call failed without an answer to whether its command or order was
 * stored: it may have been, by this or an earlier attempt. It is false for every read. False does
 * not say that nothing was stored: a {@link Rejected} command always was, and so was the reply of
 * a {@link WaitNotOpen}.
 */
import type { ErrorCode } from "./models.js";

/** What a code of the gateway looks like. Anything else is not printed. */
const PRINTABLE_CODE = /^[a-z_]{1,64}$/;
/** What the name of an error looks like. Anything else is not kept. */
const PRINTABLE_NAME = /^[A-Za-z]{1,64}$/;

/** On the prototype, so that it is not a property of each error. */
function named(cls: { prototype: Error }, name: string): void {
  Object.defineProperty(cls.prototype, "name", { value: name, configurable: true, writable: true });
}

/** The base of every error of this client. */
export class TrusoError extends Error {
  static {
    named(this, "TrusoError");
  }

  // Private, so that no way of printing the error shows it.
  #idempotencyKey: string | undefined;

  /**
   * The key of the `send` or `reply` that failed; `undefined` for every other call. Sent again
   * with it, the command is the same one and not a second, within the agent's dedupe window.
   */
  get idempotencyKey(): string | undefined {
    return this.#idempotencyKey;
  }

  /** Set by the client on what `send` and `reply` throw. */
  set idempotencyKey(key: string | undefined) {
    this.#idempotencyKey = key;
  }
}

/** What an {@link ApiError} is made of, besides its status, code and message. */
export interface ApiErrorInit {
  /** The `Retry-After` header in milliseconds, if it held a number of seconds. */
  retryAfterMs?: number | undefined;
  /** Whether it is unknown if the command was stored. */
  maybeStored?: boolean | undefined;
}

/**
 * The gateway answered with an error.
 *
 * The class itself is thrown for a code this version does not know; the codes it knows each have a
 * subclass.
 */
export class ApiError extends TrusoError {
  static {
    named(this, "ApiError");
  }

  /** The HTTP status. */
  readonly status: number;
  /** The `Retry-After` header in milliseconds, if it held a number of seconds. */
  readonly retryAfterMs: number | undefined;
  /** Whether it is unknown if the command was stored (see the module's text). */
  maybeStored: boolean;
  #code: string;
  #gatewayMessage: string;

  constructor(status: number, code: string, gatewayMessage: string, init: ApiErrorInit = {}) {
    super(`status ${status}, code ${PRINTABLE_CODE.test(code) ? code : "?"}`);
    this.status = status;
    this.retryAfterMs = init.retryAfterMs;
    this.maybeStored = init.maybeStored ?? false;
    this.#code = code;
    this.#gatewayMessage = gatewayMessage;
  }

  /** The gateway's error code; a newer gateway may send one that is not listed. */
  get code(): ErrorCode | (string & {}) {
    return this.#code;
  }

  /** The gateway's message, as it was sent. It is not part of `message`. */
  get gatewayMessage(): string {
    return this.#gatewayMessage;
  }
}

/** 400 `bad_request`: the request is not valid. */
export class BadRequest extends ApiError {
  static {
    named(this, "BadRequest");
  }
}

/** 401 `unauthorized`: the token is missing or not known. */
export class Unauthorized extends ApiError {
  static {
    named(this, "Unauthorized");
  }
}

/** 403 `forbidden`: the token does not allow this request. */
export class Forbidden extends ApiError {
  static {
    named(this, "Forbidden");
  }
}

/** 404 `not_found`: the agent type is not served. */
export class NotFound extends ApiError {
  static {
    named(this, "NotFound");
  }
}

/** 409 `wait_not_open`: the reply was stored, and its wait is not open. */
export class WaitNotOpen extends ApiError {
  static {
    named(this, "WaitNotOpen");
  }

  /** Whether this answered a retry: an earlier attempt may then have closed the wait. */
  readonly afterRetry: boolean;

  constructor(
    status: number,
    code: string,
    gatewayMessage: string,
    init: ApiErrorInit & { afterRetry?: boolean | undefined } = {},
  ) {
    super(status, code, gatewayMessage, init);
    this.afterRetry = init.afterRetry ?? false;
  }
}

/** 413 `payload_too_large`: the request body is too large. */
export class PayloadTooLarge extends ApiError {
  static {
    named(this, "PayloadTooLarge");
  }
}

/** 422 `rejected`: the command was stored and the agent rejected it. */
export class Rejected extends ApiError {
  static {
    named(this, "Rejected");
  }

  /** Where the command is stored. */
  readonly partition: number;
  /** Where the command is stored. */
  readonly offset: number;
  #reason: string;

  constructor(
    status: number,
    code: string,
    gatewayMessage: string,
    init: ApiErrorInit & { reason: string; partition: number; offset: number },
  ) {
    super(status, code, gatewayMessage, init);
    this.partition = init.partition;
    this.offset = init.offset;
    this.#reason = init.reason;
  }

  /** The runtime's code for why; `agent` if the agent rejected it or failed on it. */
  get reason(): string {
    return this.#reason;
  }
}

/** 500 `storage_error`: storage failed. */
export class StorageFailed extends ApiError {
  static {
    named(this, "StorageFailed");
  }
}

/** 503 `overloaded`: the gateway is at capacity. Nothing was stored. */
export class Overloaded extends ApiError {
  static {
    named(this, "Overloaded");
  }
}

/** 503 `not_ready`: the gateway is not ready. Nothing was stored. */
export class NotReady extends ApiError {
  static {
    named(this, "NotReady");
  }
}

/** 503 `storage_unavailable`: storage is away. */
export class StorageUnavailable extends ApiError {
  static {
    named(this, "StorageUnavailable");
  }
}

/** The name of what was thrown, or its type if it is not an error. */
function kindOf(cause: unknown): string {
  if (!(cause instanceof Error)) return typeof cause;
  return PRINTABLE_NAME.test(cause.name) ? cause.name : "Error";
}

/** No answer: the connection failed or the attempt timed out. */
export class TransportError extends TrusoError {
  static {
    named(this, "TransportError");
  }

  /**
   * The `name` of what `fetch` threw, such as `TypeError` or `TimeoutError`. The error itself is
   * not kept: it may hold the request's URL or headers.
   */
  readonly causeType: string;
  /** Whether it is unknown if the command was stored (see the module's text). */
  maybeStored: boolean;

  constructor(cause: unknown, init: { maybeStored: boolean }) {
    const causeType = kindOf(cause);
    super(`no answer (${causeType})`);
    this.causeType = causeType;
    this.maybeStored = init.maybeStored;
  }
}

/** An answer this client cannot read, from the gateway or from something in between. */
export class UnexpectedResponse extends TrusoError {
  static {
    named(this, "UnexpectedResponse");
  }

  /** The HTTP status. */
  readonly status: number;
  /** Whether it is unknown if the command was stored (see the module's text). */
  maybeStored: boolean;

  constructor(status: number, init: { maybeStored?: boolean | undefined } = {}) {
    super(`status ${status}`);
    this.status = status;
    this.maybeStored = init.maybeStored ?? false;
  }
}
