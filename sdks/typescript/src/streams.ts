/**
 * The streams of the client: what a stream says over as many connections as it takes, and the
 * iterator that the caller reads and stops.
 */
import {
  type Page,
  pageRequest,
  parseEvent,
  parseOutputsPage,
  type Request,
  StreamEnded,
  streamRequest,
} from "./core.js";
import { TransportError, TrusoError } from "./errors.js";
import { FollowState, Reconnects, resumeAfter } from "./follow.js";
import type { Output } from "./models.js";
import { GAP, type Gap, isGap } from "./outcomes.js";
import { SseParser } from "./sse.js";
import { type Connection, isReason, sleep, type Transport } from "./transport.js";

type Item = Output | Gap;

/**
 * The items of a stream, read with `for await` or `next()`. Leaving the loop closes it, and so
 * does `return()`, also while a `next()` is waiting.
 */
export interface ItemStream<T> {
  next(): Promise<IteratorResult<T, undefined>>;
  /** Closes the connection. Nothing is asked of the gateway afterwards. */
  return(): Promise<IteratorResult<T, undefined>>;
  [Symbol.asyncIterator](): this;
}

/** What `return()` aborts with: the end that the caller asked for, and no failure. */
const RETURNED = Symbol("returned");
const DONE = { done: true, value: undefined } as const;

/**
 * An iterator over `make`, which has to stop, and leave nothing behind, when its signal aborts.
 *
 * A generator alone would take a `return()` only after the `next()` in flight, which may wait for
 * ever. Its state is private, so that printing it shows nothing.
 */
class Stream<T> implements ItemStream<T> {
  #items: AsyncGenerator<T, void, void>;
  #stop = new AbortController();
  #caller: AbortSignal | undefined;
  #abort = (): void => this.#stop.abort(this.#caller?.reason);
  #ended = false;
  #listening = false;

  constructor(
    make: (signal: AbortSignal) => AsyncGenerator<T, void, void>,
    caller: AbortSignal | undefined,
  ) {
    this.#items = make(this.#stop.signal);
    this.#caller = caller ?? undefined;
  }

  async next(): Promise<IteratorResult<T, undefined>> {
    if (this.#ended) return DONE;
    try {
      if (this.#caller?.aborted) {
        // Also of a stream that was not being read: what it holds is not yielded any more.
        this.#abort();
        await this.#items.return();
        throw this.#caller.reason;
      }
      if (!this.#listening) {
        // Only now: a stream that is never read leaves nothing on the caller's signal.
        this.#caller?.addEventListener("abort", this.#abort, { once: true });
        this.#listening = true;
      }
      const result = await this.#items.next();
      if (result.done !== true) return result;
      this.#end();
      return DONE;
    } catch (error) {
      this.#end();
      if (error === RETURNED) return DONE;
      throw error;
    }
  }

  async return(): Promise<IteratorResult<T, undefined>> {
    this.#stop.abort(RETURNED);
    this.#end();
    await this.#items.return();
    return DONE;
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  #end(): void {
    this.#ended = true;
    this.#caller?.removeEventListener("abort", this.#abort);
  }
}

/** What a stream says, over as many connections as it takes. It ends only by throwing. */
async function* live(
  transport: Transport,
  reconnects: Reconnects,
  /** Told whether a connection was open before. */
  requestFor: (connected: boolean) => Request,
  signal: AbortSignal,
  gapOnReconnect = false,
): AsyncGenerator<Item, never, void> {
  let connected = false;
  for (;;) {
    signal.throwIfAborted();
    const request = requestFor(connected);
    let connection: Connection | undefined;
    let failure: TrusoError;
    try {
      connection = await transport.open(request, signal);
      if (connected && gapOnReconnect) yield GAP;
      connected = true;
      const parser = new SseParser();
      for (let chunk = await connection.read(); chunk; chunk = await connection.read()) {
        for (const event of parser.feed(chunk)) {
          // Between two events of one chunk nothing else notices.
          signal.throwIfAborted();
          reconnects.received();
          const item = parseEvent(event);
          if (item !== undefined) yield item;
        }
      }
      failure = new TransportError(new StreamEnded(), { maybeStored: false });
    } catch (error) {
      if (!(error instanceof TrusoError) || isReason(error, signal)) throw error;
      failure = error;
    } finally {
      connection?.close();
    }
    const delay = reconnects.nextDelayMs(request, failure);
    if (delay === undefined) throw failure;
    await sleep(delay, signal);
  }
}

/** A page for a `follow`, which waits out what a stream would. */
async function outputsPage(
  transport: Transport,
  reconnects: Reconnects,
  request: Request,
  signal: AbortSignal,
): Promise<Page<Output>> {
  for (;;) {
    let failure: TrusoError;
    try {
      const { status, headers, body } = await transport.once(request, signal);
      const page = parseOutputsPage(status, headers, body);
      reconnects.received();
      return page;
    } catch (error) {
      if (!(error instanceof TrusoError) || isReason(error, signal)) throw error;
      failure = error;
    }
    const delay = reconnects.nextDelayMs(request, failure);
    if (delay === undefined) throw failure;
    await sleep(delay, signal);
  }
}

/** Throws, without quoting it, `TypeError` or `RangeError` for what no output's `seq` can be. */
function checkLastSeq(lastSeq: number): void {
  if (!Number.isInteger(lastSeq)) throw new TypeError("lastSeq is an integer");
  if (lastSeq < 0 || !Number.isSafeInteger(lastSeq)) {
    throw new RangeError(`lastSeq is from 0 to ${Number.MAX_SAFE_INTEGER}`);
  }
}

export function agentStream(
  transport: Transport,
  type: string,
  id: string,
  lastSeq: number | undefined,
  caller: AbortSignal | undefined,
): ItemStream<Item> {
  // Now and not when it is first read: what is wrong is the call.
  if (lastSeq !== undefined) checkLastSeq(lastSeq);
  return new Stream<Item>(async function* (signal) {
    let last = lastSeq;
    const requestFor = (connected: boolean): Request =>
      streamRequest(type, id, resumeAfter(last, connected), transport.options);
    const reconnects = new Reconnects(transport.options.maxReconnects);
    for await (const item of live(transport, reconnects, requestFor, signal)) {
      if (!isGap(item)) last = item.seq;
      yield item;
    }
  }, caller);
}

export function typeStream(
  transport: Transport,
  type: string,
  caller: AbortSignal | undefined,
): ItemStream<Item> {
  const requestFor = (): Request => streamRequest(type, undefined, undefined, transport.options);
  return new Stream<Item>(
    (signal) =>
      live(transport, new Reconnects(transport.options.maxReconnects), requestFor, signal, true),
    caller,
  );
}

export function followStream(
  transport: Transport,
  type: string,
  id: string,
  cursor: string | undefined,
  caller: AbortSignal | undefined,
): ItemStream<Output> {
  return new Stream<Output>(async function* (signal) {
    const state = new FollowState(cursor);
    const reconnects = new Reconnects(transport.options.maxReconnects);
    const requestFor = (): Request => streamRequest(type, id, state.lastEventId, transport.options);
    // Opened when first read, after the first pages.
    const items = live(transport, reconnects, requestFor, signal);
    try {
      for (;;) {
        while (state.paging) {
          const request = pageRequest(
            "outputs",
            type,
            id,
            state.cursor,
            undefined,
            transport.options,
          );
          yield* state.paged(await outputsPage(transport, reconnects, request, signal));
        }
        const { value: item } = await items.next();
        if (isGap(item)) state.gap();
        else if (state.take(item)) yield item;
      }
    } finally {
      await items.return(undefined as never);
    }
  }, caller);
}
