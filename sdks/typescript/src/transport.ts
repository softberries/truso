/**
 * What moves the bytes of a client's calls, and waits: one attempt with its timeout, the one retry
 * loop, and the connection of a stream. What is retried and how an answer is read is decided in
 * `core.ts`.
 */
import {
  carryMaybeStored,
  isEventStream,
  type Options,
  parseError,
  type Request,
  RetryPolicy,
} from "./core.js";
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

/** The body of a stream's answer, read under the idle timeout. */
export interface Connection {
  /** The next bytes, or `undefined` at the end. Rejects as {@link Transport.open} does. */
  read(): Promise<Uint8Array | undefined>;
  /** Cancels the body and aborts the request. It may be called again. */
  close(): void;
}

const timeoutError = (): DOMException => new DOMException("the attempt timed out", "TimeoutError");

/** Waits, unless `signal` aborts, which rejects with its reason. */
export function sleep(ms: number, signal: AbortSignal | undefined): Promise<void> {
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

  #url(request: Request): string {
    const query = new URLSearchParams(request.query).toString();
    return this.options.baseUrl + request.path + (query === "" ? "" : `?${query}`);
  }

  /**
   * One attempt. Rejects with a {@link TransportError} if there is no answer within the request's
   * time, and with the reason of `signal`, as it is, if that aborts.
   */
  async once(request: Request, signal: AbortSignal | undefined): Promise<Answer> {
    signal?.throwIfAborted();
    // Not `this.#fetch(...)`: a browser's `fetch` refuses to be called on another object.
    const send = this.#fetch;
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
      const response = await send(this.#url(request), initOf(request, attempt.signal));
      const body = new Uint8Array(await response.arrayBuffer());
      return { status: response.status, headers: response.headers, body };
    } catch (cause) {
      signal?.throwIfAborted();
      const why = timedOut ? timeoutError() : cause;
      throw new TransportError(why, { maybeStored: request.mutating });
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
    }
  }

  /**
   * Asks for a stream, once. `request.timeoutMs` is the longest it is waited for without hearing
   * anything: for the headers, and then for each read. No time passes while nothing is being read.
   *
   * Rejects with the error of an answer that is not a stream, with a {@link TransportError} if
   * there is none, and with the reason of `signal`, as it is, if that aborts. Aborting `signal`
   * closes the connection at once, read or not. Nothing is left behind when it rejects.
   */
  async open(request: Request, signal: AbortSignal): Promise<Connection> {
    signal.throwIfAborted();
    const send = this.#fetch;
    const attempt = new AbortController();
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    const close = (): void => {
      signal.removeEventListener("abort", close);
      // The body of a `fetch` of the caller's own may not listen to the signal.
      void reader?.cancel().catch(() => {});
      attempt.abort();
    };
    const heard = async <T>(wait: () => Promise<T>): Promise<T> => {
      let timedOut = false;
      const timer = setTimeout(
        () => {
          timedOut = true;
          close();
        },
        Math.min(request.timeoutMs, MAX_TIMER_MS),
      );
      try {
        const value = await wait();
        // A read that `close` ended says the body is over.
        signal.throwIfAborted();
        if (timedOut) throw timeoutError();
        return value;
      } catch (cause) {
        close();
        signal.throwIfAborted();
        throw new TransportError(timedOut ? timeoutError() : cause, { maybeStored: false });
      } finally {
        clearTimeout(timer);
      }
    };

    signal.addEventListener("abort", close, { once: true });
    const response = await heard(() => send(this.#url(request), initOf(request, attempt.signal)));
    if (!isEventStream(response.status, response.headers)) {
      const body = await heard(async () => new Uint8Array(await response.arrayBuffer()));
      close();
      throw parseError(response.status, response.headers, body, { mutating: false });
    }
    reader = response.body?.getReader();
    return {
      read: async () => {
        const chunk = reader === undefined ? undefined : await heard(() => reader!.read());
        return chunk?.value;
      },
      close,
    };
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

/** Whether `error` is what the caller aborted with. A `signal` of `null` is none. */
export function isReason(error: unknown, signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true && error === signal.reason;
}

function initOf(request: Request, signal: AbortSignal): RequestInit {
  return {
    method: request.method,
    headers: request.headers,
    body: (request.body as Uint8Array<ArrayBuffer> | undefined) ?? null,
    // A redirect is an answer that is not the gateway's; nothing is sent after it.
    redirect: "manual",
    signal,
  };
}
