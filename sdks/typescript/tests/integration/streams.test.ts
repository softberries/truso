// The streams of the client against a real gateway and node.
//
// What the gateway sends is what its own tests show, in `crates/truso-gateway/tests/read.rs`.
// Every wait here has a bound: a stream that yields nothing fails its test.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import {
  type Agent,
  Client,
  Forbidden,
  GAP,
  type Gap,
  isGap,
  NotReady,
  type Output,
  StorageUnavailable,
  TransportError,
} from "../../src/index.js";
import { close, next, pull, sleep, take, until, WAIT_MS, within } from "../bounded.js";
import { CLOSE_HOOK_MS, type Env, sdkEnvBinary, START_HOOK_MS, startEnv } from "./env.js";
import { Wire } from "./wire.js";

const BINARY = sdkEnvBinary();
const ADD_1 = { Add: { amount: 1 } };
const LONG = 120_000;
const TEST_MS = 300_000;

type Item = Output | Gap;
type Items = AsyncIterator<Item>;

/** Adds 1 to the counter and returns the seq of its output. */
async function add(agent: Agent): Promise<number> {
  const outcome = await within(agent.send(ADD_1, { wait: "output", waitTimeoutMs: LONG }), LONG);
  if (outcome.kind !== "accepted" || outcome.output === undefined) {
    throw new Error(`the command was ${outcome.kind}`);
  }
  return outcome.output.seq;
}

/**
 * The items up to the first that is `done`, all of them within one bound. `pending` is a `next()`
 * already asked for.
 */
async function readUntil(
  stream: Items,
  done: (item: Item) => boolean,
  pending: Promise<IteratorResult<Item>> = stream.next(),
): Promise<Item[]> {
  const deadline = Date.now() + WAIT_MS;
  const got: Item[] = [];
  let asked = pending;
  for (;;) {
    const result = await within(asked, Math.max(1, deadline - Date.now()), "the item wanted");
    if (result.done === true) throw new Error("the stream ended");
    got.push(result.value);
    if (done(result.value)) return got;
    asked = stream.next();
  }
}

const valueOf = (item: Item): unknown =>
  isGap(item) ? "gap" : (item.payload as { value: number }).value;
const seqOf = (item: Item): number => (isGap(item) ? -1 : item.seq);
const outputFrom =
  (seq: number) =>
  (item: Item): boolean =>
    seqOf(item) >= seq;

/** The next item of a pull already made. */
async function itemOf<T extends Item>(pending: Promise<IteratorResult<T>>): Promise<T> {
  const result = await within(pending, WAIT_MS, "the next item of a stream");
  if (result.done === true) throw new Error("the stream ended");
  return result.value;
}

async function restartGateway(env: Env): Promise<void> {
  try {
    await env.stopGateway();
  } finally {
    await env.startGateway();
  }
}

describe.skipIf(BINARY === undefined)("streams", { timeout: TEST_MS }, () => {
  let env: Env;

  beforeAll(async () => {
    env = await startEnv();
  }, START_HOOK_MS);
  afterAll(async () => {
    await env?.close();
  }, CLOSE_HOOK_MS);

  const counter = (
    id: string,
    { at = env, token = "all", wire }: { at?: Env; token?: keyof Env["tokens"]; wire?: Wire } = {},
  ): Agent =>
    new Client(at.baseUrl, at.tokens[token], wire && { fetch: wire.fetch }).agent(
      at.types.counter,
      id,
    );

  test("stream yields new outputs in order", async () => {
    const id = randomUUID();
    const wire = new Wire();
    await add(counter(id));
    const stream = counter(id, { wire }).stream();
    const first = stream.next();
    await wire.opened();

    const sent = [await add(counter(id)), await add(counter(id)), await add(counter(id))];

    const got = [await itemOf(first), ...(await take(stream, 2))];
    expect(got.map(seqOf)).toEqual(sent);
    expect(got.map(valueOf)).toEqual([2, 3, 4]);
    await close(stream);
  });

  test("stream resumes after a gateway restart without loss or repeat", async () => {
    const id = randomUUID();
    const wire = new Wire();
    const agent = counter(id);
    const stream = counter(id, { wire }).stream();
    const first = stream.next();
    await wire.opened();
    await add(agent);
    await add(agent);
    const got = [await itemOf(first), await next(stream)];

    // Commands stored while no node runs are processed once the gateway is gone.
    await env.stopNode();
    try {
      for (let i = 0; i < 3; i += 1) await within(agent.send(ADD_1), LONG);
      await env.stopGateway();
      await env.startNode();
    } finally {
      await env.startNode();
      await env.startGateway();
    }

    // One made after the stream is back arrives; until then, send more.
    const pending = stream.next();
    await wire.opened(2);
    let last = await add(agent);
    got.push(...(await readUntil(stream, outputFrom(last), pending)));
    // And two more, so that there are neighbours after the reconnect.
    await add(agent);
    last = await add(agent);
    got.push(...(await readUntil(stream, outputFrom(last))));

    const seqs = got.filter((item) => !isGap(item)).map(seqOf);
    expect(seqs).toEqual([...new Set(seqs)].sort((a, b) => a - b));
    expect(got.slice(0, 2).map(valueOf)).toEqual([1, 2]);
    // The counter adds 1 each time: only a gap may stand where a value is skipped.
    for (let i = 1; i < got.length; i += 1) {
      const [earlier, later] = [got[i - 1]!, got[i]!];
      if (!isGap(earlier) && !isGap(later)) {
        expect(valueOf(later), String(got.map(valueOf))).toBe((valueOf(earlier) as number) + 1);
      }
    }
    await close(stream);
  });

  test("a stream disconnected before its first output yields a gap", async () => {
    const wire = new Wire();
    const stream = counter(randomUUID(), { wire }).stream();
    const first = stream.next();
    await wire.opened();

    await restartGateway(env);

    expect(await itemOf(first)).toBe(GAP);
    await close(stream);
  });

  test("a type stream yields a gap after a reconnect", async () => {
    const id = randomUUID();
    const wire = new Wire();
    const client = new Client(env.baseUrl, env.tokens.all, { fetch: wire.fetch });
    const stream = client.type(env.types.counter).stream();
    let pending = stream.next();
    await wire.opened();

    await restartGateway(env);

    // Outputs of the type from before the restart may come first.
    await readUntil(stream, isGap, pending);
    pending = stream.next();
    await wire.opened(2);
    const sent = await add(counter(id));
    const mine = await readUntil(stream, (item) => !isGap(item) && item.agent_id === id, pending);
    expect(seqOf(mine.at(-1)!)).toBe(sent);
    await close(stream);
  });

  test("follow yields history, then what is new", async () => {
    const id = randomUUID();
    const wire = new Wire();
    const agent = counter(id);
    const history = [await add(agent), await add(agent), await add(agent)];
    const stream = counter(id, { wire }).follow();

    const got = await take(stream, 3);
    const pending = stream.next();
    await wire.opened();
    const live = [await add(agent), await add(agent)];
    got.push(await itemOf(pending), await next(stream));

    expect(got.map(seqOf)).toEqual([...history, ...live]);
    await close(stream);
  });

  test("follow on an agent without outputs gets the first one", async () => {
    const id = randomUUID();
    const wire = new Wire();
    const stream = counter(id, { wire }).follow();
    const first = stream.next();
    await wire.opened();

    const sent = await add(counter(id));

    expect(seqOf(await itemOf(first))).toBe(sent);
    await close(stream);
  });

  describe("breaking out closes the request", () => {
    test.each(["stream", "follow"] as const)("%s", async (method) => {
      const id = randomUUID();
      const wire = new Wire();
      const agent = counter(id);
      const stream = counter(id, { wire })[method]();
      const read = async (): Promise<number> => {
        for await (const item of stream) return seqOf(item);
        throw new Error("the stream ended");
      };
      const first = read();
      await wire.opened();
      const sent = await add(agent);

      expect(await within(first)).toBe(sent);

      await expectClosed(wire, agent);
      expect((await pull(stream)).done).toBe(true);
    });
  });

  test.each(["stream", "follow"] as const)(
    "aborting the signal ends the iterator with AbortError: %s",
    async (method) => {
      const id = randomUUID();
      const wire = new Wire();
      const agent = counter(id);
      const caller = new AbortController();
      const stream = counter(id, { wire })[method]({ signal: caller.signal });
      const waiting = stream.next().catch((error: unknown) => error);
      await wire.opened();

      caller.abort();

      const failure = await within(waiting, 10_000);
      expect((failure as Error).name).toBe("AbortError");
      await expectClosed(wire, agent);
      expect((await pull(stream)).done).toBe(true);
    },
  );

  test.each(["stream", "follow"] as const)(
    "return() ends a next() that waits: %s",
    async (method) => {
      const id = randomUUID();
      const wire = new Wire();
      const stream = counter(id, { wire })[method]();
      const waiting = stream.next();
      await wire.opened();

      await close(stream);

      expect((await within(waiting, 10_000)).done).toBe(true);
      await expectClosed(wire, counter(id));
    },
  );

  /**
   * The request of the client's stream is aborted, and it asks nothing for 2 s, new output or
   * not. A `follow` may have read a page after it, after the gap it is opened with.
   */
  async function expectClosed(wire: Wire, writer: Agent): Promise<void> {
    await until(
      () => wire.requests.filter((request) => request.stream).at(-1)!.signal.aborted,
      10_000,
    );
    const asked = wire.requests.length;
    await add(writer);
    await sleep(2_000);
    expect(wire.requests).toHaveLength(asked);
  }

  test("a stream replays what it missed when only its connection is cut", async () => {
    const id = randomUUID();
    const wire = new Wire();
    const agent = counter(id);
    const stream = counter(id, { wire }).stream();
    const first = stream.next();
    await wire.opened();
    await add(agent);
    await add(agent);
    const got = [await itemOf(first), ...(await take(stream, 1))];

    wire.cut();
    const pending = stream.next();
    // Made while the client has no connection; the gateway stays up.
    const missed: number[] = [];
    try {
      for (let i = 0; i < 3; i += 1) missed.push(await add(agent));
      expect(wire.streams).toBe(1);
    } finally {
      wire.restore();
    }
    await wire.opened(2);
    missed.push(await add(agent));

    got.push(...(await readUntil(stream, outputFrom(missed.at(-1)!), pending)));

    // No gap, nothing lost and nothing twice.
    expect(got.map(valueOf)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(got.slice(2).map(seqOf)).toEqual(missed);
    await close(stream);
  });

  test("a stream needs only the reader token", async () => {
    const id = randomUUID();
    const wire = new Wire();
    const stream = counter(id, { token: "reader", wire }).stream();
    const first = stream.next();
    await wire.opened();

    const sent = await add(counter(id));

    expect(seqOf(await itemOf(first))).toBe(sent);
    await close(stream);
  });

  test.each(["stream", "follow"] as const)(
    "a forbidden %s throws and does not reconnect",
    async (method) => {
      const wire = new Wire();
      const agent = counter(randomUUID(), { token: "sender", wire });

      await expect(pull<Item>(agent[method]())).rejects.toBeInstanceOf(Forbidden);

      expect(wire.requests).toHaveLength(1);
    },
  );

  describe("with a small window", () => {
    let small: Env;

    beforeAll(async () => {
      small = await startEnv(["--window-records", "5"]);
    }, START_HOOK_MS);
    afterAll(async () => {
      await small?.close();
    }, CLOSE_HOOK_MS);

    test("follow is complete under restart and gap", async () => {
      const COMMANDS = 200;
      const RESTART_AT = [60, 130];
      const id = randomUUID();
      const wire = new Wire();
      const writer = counter(id, { at: small });
      const stream = counter(id, { at: small, wire }).follow();
      // Ends the three parts when one of them fails.
      const failed = new AbortController();
      const stopped = (): void => failed.signal.throwIfAborted();
      let sent = 0;
      const listedSeqs = async (): Promise<number[]> => {
        const seqs: number[] = [];
        const readAll = async (): Promise<void> => {
          for await (const output of writer.outputs()) seqs.push(output.seq);
        };
        await within(readAll());
        return seqs;
      };
      // The hand-over from the pages to the stream is made while outputs are: there is something
      // to page through, and more outputs than the window holds are made between the last page
      // and the stream. Without it the stream is open before the first output, and nothing is
      // handed over. Outputs are waited for, not stored commands, which may be processed later.
      wire.beforeStream = async () => {
        const wanted = (await listedSeqs()).length + 20;
        const deadline = Date.now() + LONG;
        while (!failed.signal.aborted && (await listedSeqs()).length < wanted) {
          if (Date.now() > deadline) throw new Error("timed out: no new outputs");
          await sleep(20);
        }
      };

      const write = async (): Promise<void> => {
        for (let number = 0; number < COMMANDS; number += 1) {
          // So that the end is not read from a page before the last reconnect.
          if (number === COMMANDS - 1) await wire.opened(1 + RESTART_AT.length);
          for (;;) {
            stopped();
            try {
              await within(writer.send(ADD_1, { idempotencyKey: `add-${number}` }), LONG);
              break;
            } catch (error) {
              const away = [TransportError, NotReady, StorageUnavailable];
              if (!away.some((cls) => error instanceof cls)) throw error;
              await sleep(50);
            }
          }
          sent = number + 1;
        }
      };
      const restart = async (): Promise<void> => {
        for (const [restarts, at] of RESTART_AT.entries()) {
          await until(() => sent >= at || failed.signal.aborted, LONG);
          stopped();
          // Each restart ends an open stream.
          await wire.opened(restarts + 1);
          await restartGateway(small);
        }
      };
      const read = async (): Promise<number[]> => {
        const seqs: number[] = [];
        await until(() => sent >= 20 || failed.signal.aborted, LONG);
        for (;;) {
          const output = await next(stream);
          seqs.push(output.seq);
          // The counter's last value: every command was applied once.
          if ((output.payload as { value: number }).value === COMMANDS) return seqs;
        }
      };

      const parts = Promise.all([write(), restart(), read()] as const);
      let seqs: number[];
      try {
        [, , seqs] = await within(parts, 180_000, "the three parts");
      } finally {
        failed.abort();
        await close(stream);
      }

      expect(wire.streams, "it did not reconnect after each restart").toBeGreaterThanOrEqual(
        1 + RESTART_AT.length,
      );
      const listed = await listedSeqs();
      expect(listed).toHaveLength(COMMANDS);
      const found = new Set(seqs);
      expect(
        listed.filter((seq) => !found.has(seq)),
        "missing",
      ).toEqual([]);
      expect(seqs).toEqual(listed);
    });
  });
});
