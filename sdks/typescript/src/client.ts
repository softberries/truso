/**
 * The client. It moves bytes and waits; what is sent, how an answer is read and what is retried is
 * decided in `core.ts`.
 */
import {
  baseUrl,
  DEFAULTS,
  eraseRequest,
  type KeyedParams,
  type Page,
  pageRequest,
  parseOwners,
  parsePage,
  parseSend,
  path,
  type RegenerateParams,
  ownersRequest,
  readyRequest,
  regenerateRequest,
  replyRequest,
  type Request,
  sendRequest,
  Token,
  type WaitParams,
} from "./core.js";
import type { DeadLetter, JournalRecord, Output, Owners } from "./models.js";
import { TransportError } from "./errors.js";
import type { SendOutcome } from "./outcomes.js";
import { MAX_TIMER_MS, Transport } from "./transport.js";

export type { Page } from "./core.js";

/** How a {@link Client} calls the gateway. */
export interface ClientOptions {
  /**
   * The longest an attempt of a call takes, its answer's body included; 30 000. A command that
   * is waited for is given longer than its wait, and never less than this.
   */
  timeoutMs?: number | undefined;
  /** How often a call is tried again; 3. */
  maxRetries?: number | undefined;
  /** How often in a row a stream tries again without hearing anything; no limit by default. */
  maxReconnects?: number | undefined;
  /**
   * What is called instead of the global `fetch`. It has to honour `init.signal`, which is how
   * a timeout and a caller's abort reach it.
   */
  fetch?: typeof fetch | undefined;
}

/** What every call takes. */
export interface CallOptions {
  /**
   * Aborting it rejects the call with the signal's reason; the call is not tried again. A command
   * that was already sent may still be stored. The reason carries no key: pass an
   * `idempotencyKey` to send the same command again.
   */
  signal?: AbortSignal | undefined;
}

/** How `send` and `reply` are waited for and keyed; the wait is `stored` unless given. */
export type SendOptions = KeyedParams & CallOptions;
/** How `erase` is waited for. */
export type EraseOptions = WaitParams & CallOptions;
/** How `regenerate` is waited for, and with which generator. */
export type RegenerateOptions = RegenerateParams & CallOptions;

/** Where a listing starts, and the items of one page. */
export interface PageOptions extends CallOptions {
  cursor?: string | undefined;
  limit?: number | undefined;
}

/**
 * The items of a listing, read page by page until there is no more for now. Iterating again
 * starts over from the cursor it was made with.
 */
export class Pager<T> implements AsyncIterable<T> {
  #fetch: (cursor: string | undefined) => Promise<Page<T>>;
  #start: string | undefined;
  #cursor: string | undefined;

  constructor(
    fetchPage: (cursor: string | undefined) => Promise<Page<T>>,
    cursor: string | undefined,
  ) {
    this.#fetch = fetchPage;
    this.#start = cursor;
    this.#cursor = cursor;
  }

  /**
   * Where to read on from: the `next` of the last page read. It is past every item of that page,
   * whether or not they were all taken.
   */
  get cursor(): string | undefined {
    return this.#cursor;
  }

  /** The pages, each with `items`, `next` and `more`. */
  async *pages(): AsyncGenerator<Page<T>, void, void> {
    let cursor = this.#start;
    for (;;) {
      const page = await this.#fetch(cursor);
      cursor = this.#cursor = page.next;
      yield page;
      if (!page.more) return;
    }
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<T, void, void> {
    for await (const page of this.pages()) yield* page.items;
  }
}

function pagerOf<T>(
  transport: Transport,
  kind: "outputs" | "journal" | "dead",
  type: string,
  id: string | undefined,
  { cursor, limit, signal }: PageOptions,
): Pager<T> {
  return new Pager<T>(
    (at) =>
      transport.call(
        pageRequest(kind, type, id, at, limit, transport.options),
        ({ status, headers, body }) => parsePage<T>(status, headers, body),
        signal,
      ),
    cursor,
  );
}

function command(
  transport: Transport,
  request: Request,
  signal: AbortSignal | undefined,
): Promise<SendOutcome> {
  const key = request.headers["Idempotency-Key"];
  return transport.command(
    request,
    ({ status, headers, body }, attempt) => parseSend(status, headers, body, { key, attempt }),
    signal,
  );
}

/** One agent of a type, made by {@link Client.agent}. */
export class Agent {
  #transport: Transport;
  #type: string;
  #id: string;

  constructor(transport: Transport, type: string, id: string) {
    path(type, id);
    this.#transport = transport;
    this.#type = type;
    this.#id = id;
  }

  /**
   * Sends a command: bytes as they are, anything else as JSON. If it fails with an error of this
   * SDK, the error's `idempotencyKey` is the key to send it again with.
   */
  async send(payload: unknown, options: SendOptions = {}): Promise<SendOutcome> {
    const { signal, wait = "stored", ...params } = options;
    const request = sendRequest(this.#type, this.#id, payload, this.#transport.options, {
      ...params,
      wait,
    });
    return command(this.#transport, request, signal);
  }

  /** Answers an open wait of the agent with JSON; fails as {@link send} does. */
  async reply(waitId: string, body: unknown, options: SendOptions = {}): Promise<SendOutcome> {
    const { signal, wait = "stored", ...params } = options;
    const request = replyRequest(this.#type, this.#id, waitId, body, this.#transport.options, {
      ...params,
      wait,
    });
    return command(this.#transport, request, signal);
  }

  /** Erases the agent's data. Not repeated if it may have been stored. */
  async erase(options: EraseOptions = {}): Promise<SendOutcome> {
    const { signal, wait = "stored", ...params } = options;
    const request = eraseRequest(this.#type, this.#id, this.#transport.options, {
      ...params,
      wait,
    });
    return command(this.#transport, request, signal);
  }

  /** Rebuilds the context view. Not repeated if it may have been stored. */
  async regenerate(options: RegenerateOptions = {}): Promise<SendOutcome> {
    const { signal, wait = "stored", ...params } = options;
    const request = regenerateRequest(this.#type, this.#id, this.#transport.options, {
      ...params,
      wait,
    });
    return command(this.#transport, request, signal);
  }

  /** What the agent put out; `limit` is of one page. */
  outputs(options: PageOptions = {}): Pager<Output> {
    return pagerOf(this.#transport, "outputs", this.#type, this.#id, options);
  }

  /** The agent's journal; `limit` is of one page. */
  journal(options: PageOptions = {}): Pager<JournalRecord> {
    return pagerOf(this.#transport, "journal", this.#type, this.#id, options);
  }
}

/** An agent type, made by {@link Client.type}. */
export class AgentType {
  #transport: Transport;
  #type: string;

  constructor(transport: Transport, type: string) {
    path(type);
    this.#transport = transport;
    this.#type = type;
  }

  /** The type's dead letters; `limit` is of one page. */
  dead(options: PageOptions = {}): Pager<DeadLetter> {
    return pagerOf(this.#transport, "dead", this.#type, undefined, options);
  }

  /** Which node runs each partition. */
  async owners(options: CallOptions = {}): Promise<Owners> {
    return this.#transport.call(
      ownersRequest(this.#type, this.#transport.options),
      ({ status, headers, body }) => parseOwners(status, headers, body),
      options.signal,
    );
  }
}

/**
 * A client of one gateway. It holds nothing between calls, so there is nothing to close.
 */
export class Client {
  #transport: Transport;

  /**
   * Throws `RangeError`, which quotes neither, for a base URL or a token that cannot be used, and
   * for an option out of range.
   */
  constructor(base: string, token: string | undefined, options: ClientOptions = {}) {
    const { timeoutMs = DEFAULTS.timeoutMs, maxReconnects } = options;
    if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_TIMER_MS) {
      throw new RangeError(`timeoutMs is an integer from 1 to ${MAX_TIMER_MS}`);
    }
    if (maxReconnects !== undefined && !(Number.isInteger(maxReconnects) && maxReconnects >= 0)) {
      throw new RangeError("maxReconnects is a non-negative integer");
    }
    const send = options.fetch ?? ((input, init) => fetch(input, init));
    this.#transport = new Transport(
      {
        baseUrl: baseUrl(base),
        timeoutMs,
        maxRetries: options.maxRetries ?? DEFAULTS.maxRetries,
        maxReconnects,
        userAgent: DEFAULTS.userAgent,
        token: token === undefined ? undefined : new Token(token),
      },
      send,
    );
  }

  /** Whether the gateway answers that it is ready. One attempt, without the token. */
  async ready(options: CallOptions = {}): Promise<boolean> {
    const request = readyRequest(this.#transport.options);
    try {
      return (await this.#transport.once(request, options.signal)).status === 200;
    } catch (error) {
      if (error instanceof TransportError && error !== options.signal?.reason) return false;
      throw error;
    }
  }

  /** One agent. Nothing is asked of the gateway. */
  agent(type: string, id: string): Agent {
    return new Agent(this.#transport, type, id);
  }

  /** An agent type. Nothing is asked of the gateway. */
  type(type: string): AgentType {
    return new AgentType(this.#transport, type);
  }
}
