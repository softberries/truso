/**
 * What moves the bytes of a client's calls, and waits: one attempt with its timeout, and the one
 * retry loop. What is retried and how an answer is read is decided in `core.ts`.
 */
import { carryMaybeStored, type Options, type Request, RetryPolicy } from "./core.js";
import { TransportError, TrusoError } from "./errors.js";

/** The longest a timer holds; a longer one fires at once. */
export const MAX_TIMER_MS = 2 ** 31 - 1;

/** An answer with its body read. */
export interface Answer {
  status: number;
  headers: Headers;
  body: Uint8Array;
}

/** Makes what a call returns of the answer of its attempt, counted from 0, or throws. */
export type Read<T> = (answer: Answer, attempt: number) => T;

/** Waits, unless `signal` aborts, which rejects with its reason. */
function sleep(ms: number, signal: AbortSignal | undefined): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const abort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", abort, { once: true });
  });
}

/** How the calls of one client are made. */
export class Transport {
  readonly options: Options;
  #policy: RetryPolicy;
  #fetch: typeof fetch;

  /** Throws `RangeError` if `maxRetries` cannot be used. */
  constructor(options: Options, fetchImpl: typeof fetch) {
    this.options = options;
    this.#policy = new RetryPolicy(options.maxRetries);
    this.#fetch = fetchImpl;
  }

  /**
   * One attempt. Rejects with a {@link TransportError} if there is no answer within the request's
   * time, and with the reason of `signal`, as it is, if that aborts.
   */
  async once(request: Request, signal: AbortSignal | undefined): Promise<Answer> {
    signal?.throwIfAborted();
    // Not `this.#fetch(...)`: a browser's `fetch` refuses to be called on another object.
    const send = this.#fetch;
    const query = new URLSearchParams(request.query).toString();
    const attempt = new AbortController();
    let timedOut = false;
    const timer = setTimeout(
      () => {
        timedOut = true;
        attempt.abort();
      },
      Math.min(request.timeoutMs, MAX_TIMER_MS),
    );
    const abort = (): void => attempt.abort(signal?.reason);
    signal?.addEventListener("abort", abort, { once: true });
    try {
      const response = await send(
        this.options.baseUrl + request.path + (query === "" ? "" : `?${query}`),
        {
          method: request.method,
          headers: request.headers,
          body: (request.body as Uint8Array<ArrayBuffer> | undefined) ?? null,
          // A redirect is an answer that is not the gateway's; nothing is sent after it.
          redirect: "manual",
          signal: attempt.signal,
        },
      );
      const body = new Uint8Array(await response.arrayBuffer());
      return { status: response.status, headers: response.headers, body };
    } catch (cause) {
      signal?.throwIfAborted();
      const why = timedOut ? new DOMException("the attempt timed out", "TimeoutError") : cause;
      throw new TransportError(why, { maybeStored: request.mutating });
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
    }
  }

  /** Attempts until `read` returns or the failure is not one to retry. */
  async call<T>(request: Request, read: Read<T>, signal: AbortSignal | undefined): Promise<T> {
    let maybeStored = false;
    for (let attempt = 0; ; attempt += 1) {
      let failure: TrusoError;
      try {
        return read(await this.once(request, signal), attempt);
      } catch (error) {
        // The caller's reason may be anything, an error of this SDK too: it is left as it is.
        if (!(error instanceof TrusoError) || isReason(error, signal)) throw error;
        failure = error;
      }
      maybeStored = carryMaybeStored(failure, maybeStored);
      const delay = this.#policy.nextDelayMs(request, attempt, failure);
      if (delay === undefined) throw failure;
      await sleep(delay, signal);
    }
  }

  /**
   * As {@link call}, for a command or an order: an error of this SDK is given the key of the
   * request, so that the same command can be sent again.
   */
  async command<T>(request: Request, read: Read<T>, signal: AbortSignal | undefined): Promise<T> {
    try {
      return await this.call(request, read, signal);
    } catch (error) {
      if (error instanceof TrusoError && !isReason(error, signal)) {
        error.idempotencyKey = request.headers["Idempotency-Key"];
      }
      throw error;
    }
  }
}

function isReason(error: unknown, signal: AbortSignal | undefined): boolean {
  return signal !== undefined && signal.aborted && error === signal.reason;
}
