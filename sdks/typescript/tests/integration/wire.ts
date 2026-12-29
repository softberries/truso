// What stands between a client and the gateway in a test: a `fetch` that says what was asked and
// which streams were answered, and that can lose its connections.
import { until } from "../bounded.js";

export class Wire {
  /** Every request, with the signal the client gave it. */
  readonly requests: { url: URL; signal: AbortSignal; stream: boolean }[] = [];
  /** How many event streams were answered: a refused attempt is not one. */
  streams = 0;
  /** Awaited before the first request of a stream is sent. */
  beforeStream: (() => Promise<void>) | undefined;
  #open = new Set<AbortController>();
  #passing: Promise<void> = Promise.resolve();
  #restore: () => void = () => {};

  readonly fetch: typeof fetch = async (input, init = {}) => {
    const signal = init.signal!;
    const stream = new Headers(init.headers).get("accept") === "text/event-stream";
    this.requests.push({ url: new URL(input as string), signal, stream });
    await this.#held(signal);
    if (stream && this.beforeStream !== undefined) {
      const wait = this.beforeStream;
      this.beforeStream = undefined;
      await wait();
    }
    const connection = new AbortController();
    this.#open.add(connection);
    const abort = (): void => connection.abort(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    const response = await fetch(input, { ...init, signal: connection.signal });
    if (response.headers.get("content-type")?.startsWith("text/event-stream")) this.streams += 1;
    return response;
  };

  /** Waits until that many streams have been answered. */
  opened(count = 1): Promise<void> {
    return until(() => this.streams >= count);
  }

  /** Closes every connection; new requests are held until {@link restore}. */
  cut(): void {
    this.#passing = new Promise((done) => (this.#restore = done));
    for (const connection of this.#open) connection.abort(new TypeError("cut"));
    this.#open.clear();
  }

  restore(): void {
    this.#restore();
  }

  #held(signal: AbortSignal): Promise<void> {
    return new Promise((done, fail) => {
      const abort = (): void => fail(signal.reason);
      signal.addEventListener("abort", abort, { once: true });
      void this.#passing.then(() => {
        signal.removeEventListener("abort", abort);
        done();
      });
    });
  }
}
