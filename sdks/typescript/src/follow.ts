/**
 * Where a `follow` is, and when a stream connects again. No I/O.
 */
import { type Page, type Request, RetryPolicy } from "./core.js";
import type { TrusoError } from "./errors.js";
import type { Output } from "./models.js";

/**
 * Where a `follow` is: paging through what is stored, or reading the stream.
 *
 * It pages until there is no more, then reads the stream. A gap in the stream makes it page
 * again, after which it reads on from the same stream. No output is passed on whose seq is not
 * above the last one that was.
 */
export class FollowState {
  /** Where the next page is read from. */
  cursor: string | undefined;
  /** Whether a page is to be read before the stream is. */
  paging = true;
  #lastSeq: number | undefined;

  constructor(cursor: string | undefined) {
    this.cursor = cursor;
  }

  /** What the stream is opened after: 0, which finds a gap, with nothing seen. */
  get lastEventId(): number {
    return this.#lastSeq ?? 0;
  }

  /** Whether `output` is new, and so to be passed on. */
  take(output: Output): boolean {
    if (this.#lastSeq !== undefined && output.seq <= this.#lastSeq) return false;
    this.#lastSeq = output.seq;
    return true;
  }

  /** Moves past a page that was read; returns its new outputs. */
  paged(page: Page<Output>): Output[] {
    this.cursor = page.next;
    this.paging = page.more;
    return page.items.filter((output) => this.take(output));
  }

  /** The stream may have left something out. */
  gap(): void {
    this.paging = true;
  }
}

/**
 * The `Last-Event-ID` to open an agent's stream with. With no output to resume after, a stream
 * that was open before asks from 0, which the gateway answers with a gap.
 */
export function resumeAfter(lastSeq: number | undefined, connected: boolean): number | undefined {
  return lastSeq === undefined && connected ? 0 : lastSeq;
}

/** When a stream connects again, and how often without an event or a page. */
export class Reconnects {
  #max: number | undefined;
  // What a read is retried on, without its limit.
  #rules: RetryPolicy;
  #attempts = 0;

  constructor(maxReconnects: number | undefined, random?: () => number) {
    this.#max = maxReconnects;
    this.#rules = new RetryPolicy(Number.MAX_SAFE_INTEGER, random);
  }

  /** An event or a page arrived, so the next failure is the first one again. */
  received(): void {
    this.#attempts = 0;
  }

  /** Milliseconds to wait before connecting again, or `undefined` to give up. */
  nextDelayMs(request: Request, failure: TrusoError): number | undefined {
    if (this.#max !== undefined && this.#attempts >= this.#max) return undefined;
    const delay = this.#rules.nextDelayMs(request, this.#attempts, failure);
    if (delay !== undefined) this.#attempts += 1;
    return delay;
  }
}
