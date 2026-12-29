// Every call but the streams, against a real gateway and node.
//
// What the gateway answers is what its own tests show, in `crates/truso-gateway/tests`.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import {
  type Agent,
  type AgentType,
  Client,
  type ClientOptions,
  type DeadLetter,
  Forbidden,
  NotFound,
  PayloadTooLarge,
  Rejected,
  type SendOptions,
  type SendOutcome,
  TransportError,
  Unauthorized,
  WaitNotOpen,
} from "../../src/index.js";
import { CLOSE_HOOK_MS, type Env, sdkEnvBinary, START_HOOK_MS, startEnv } from "./env.js";

const BINARY = sdkEnvBinary();
const ADD_2 = { Add: { amount: 2 } };
// Waits that must not time out, on a loaded machine neither.
const LONG = 120_000;
const TEST_MS = 240_000;
// The largest body the gateway takes: the backend's record limit less its headroom.
const BODY_LIMIT =
  (process.env["TRUSO_TEST_STORAGE"] === "postgres" ? 16 * 1024 * 1024 : 1_000_000) - 4_096;

const sleep = (ms: number): Promise<void> => new Promise((done) => setTimeout(done, ms));

async function until(condition: () => boolean | Promise<boolean>, ms = 30_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!(await condition())) {
    if (Date.now() > deadline) throw new Error("it did not happen");
    await sleep(20);
  }
}

async function items<T>(listed: AsyncIterable<T>): Promise<T[]> {
  const found: T[] = [];
  const deadline = Date.now() + 60_000;
  for await (const item of listed) {
    found.push(item);
    if (Date.now() > deadline) throw new Error("the listing did not end");
  }
  return found;
}

async function failureOf<T>(
  promise: Promise<unknown>,
  cls: abstract new (...args: never[]) => T,
): Promise<T> {
  const failure = await promise.then(
    () => {
      throw new Error("it did not fail");
    },
    (error: unknown) => error,
  );
  expect(failure).toBeInstanceOf(cls);
  return failure as T;
}

function kindOf<K extends SendOutcome["kind"]>(
  outcome: SendOutcome,
  kind: K,
): Extract<SendOutcome, { kind: K }> {
  expect(outcome.kind).toBe(kind);
  return outcome as Extract<SendOutcome, { kind: K }>;
}

const payloadOf = (value: { payload?: unknown } | undefined): { [name: string]: unknown } =>
  value?.payload as { [name: string]: unknown };

describe.skipIf(BINARY === undefined)("calls", { timeout: TEST_MS }, () => {
  let env: Env;

  beforeAll(async () => {
    env = await startEnv();
  }, START_HOOK_MS);
  afterAll(async () => {
    await env?.close();
  }, CLOSE_HOOK_MS);

  const client = (token: keyof Env["tokens"] | null = "all", options: ClientOptions = {}): Client =>
    new Client(env.baseUrl, token === null ? undefined : env.tokens[token], options);

  /** A client whose requests are counted. */
  function counted(token: keyof Env["tokens"] = "all", options: ClientOptions = {}) {
    const requests: RequestInit[] = [];
    const counting: typeof fetch = (input, init = {}) => {
      requests.push(init);
      return fetch(input, init);
    };
    return { requests, client: client(token, { ...options, fetch: counting }) };
  }

  const agentOf = (
    type: keyof Env["types"],
    id: string = randomUUID(),
    token: keyof Env["tokens"] | null = "all",
  ): Agent => client(token).agent(env.types[type], id);

  const processed = (agent: Agent, payload: unknown, options: SendOptions = {}) =>
    agent.send(payload, { wait: "processed", waitTimeoutMs: LONG, ...options });

  const output = async (agent: Agent, payload: unknown) =>
    kindOf(await agent.send(payload, { wait: "output", waitTimeoutMs: LONG }), "accepted");

  /** The dead letter of the command of `outcome`, which may take a moment. */
  async function deadLetterOf(type: AgentType, outcome: SendOutcome): Promise<DeadLetter> {
    let found: DeadLetter | undefined;
    await until(async () => {
      found = (await items(type.dead({ limit: 1 }))).find(
        (letter) => letter.partition === outcome.partition && letter.offset === outcome.offset,
      );
      return found !== undefined;
    }, 60_000);
    return found!;
  }

  test("ready", async () => {
    expect(await client(null).ready()).toBe(true);
  });

  test("send is stored", async () => {
    const outcome = kindOf(await agentOf("counter").send(ADD_2), "stored");

    expect(outcome.idempotencyKey).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-/);
    expect(outcome.offset).toBeGreaterThanOrEqual(0);
  });

  test("send processed is accepted with a seq", async () => {
    const agent = agentOf("counter");

    const outcome = kindOf(await processed(agent, ADD_2), "accepted");

    expect(outcome.output).toBeUndefined();
    const records = await items(agent.journal());
    expect(records.map((record) => record.seq)).toContain(outcome.seq);
  });

  test("send with wait output returns the output", async () => {
    const id = randomUUID();

    const outcome = await output(agentOf("counter", id), ADD_2);

    expect(outcome.output?.payload).toEqual({ value: 2 });
    expect(outcome.output?.agent_id).toBe(id);
  });

  test("the same key twice is a duplicate", async () => {
    const agent = agentOf("counter");
    kindOf(await processed(agent, ADD_2, { idempotencyKey: "key-1" }), "accepted");

    const second = kindOf(await processed(agent, ADD_2, { idempotencyKey: "key-1" }), "duplicate");

    expect(second.afterRetry).toBe(false);
    expect(second.idempotencyKey).toBe("key-1");
  });

  test("send to the idle type is pending", async () => {
    const outcome = await agentOf("idle").send(ADD_2, { wait: "processed", waitTimeoutMs: 300 });

    expect(kindOf(outcome, "pending").seq).toBeUndefined();
  });

  test("a rejection is thrown with its reason", async () => {
    const agent = agentOf("clerk");

    // Not a command of the clerk (tests/send.rs: rejected_command_is_422_with_its_reason).
    const refused = await failureOf(processed(agent, { Nope: 1 }), Rejected);

    expect([refused.status, refused.reason, refused.maybeStored]).toEqual([
      422,
      "decode_failed",
      false,
    ]);
    expect(refused.offset).toBeGreaterThanOrEqual(0);
    expect(refused.idempotencyKey).toBeDefined();

    // A reply the agent refuses.
    const wait = payloadOf((await output(agent, { Ask: "sure?" })).output)["wait"] as string;
    const reply = agent.reply(wait, "no", { wait: "processed", waitTimeoutMs: LONG });
    expect((await failureOf(reply, Rejected)).reason).toBe("agent");
  });

  test("a bytes payload comes back as base64 in the journal", async () => {
    // A command of the counter that is not valid JSON as a whole: the byte that is not UTF-8 is
    // in a field the counter skips. So the agent accepts it, and the journal can only show it as
    // base64.
    const payload = Uint8Array.from([
      ...new TextEncoder().encode('{"Add":{"amount":2,"note":"'),
      0xff,
      ...new TextEncoder().encode('"}}'),
    ]);
    const agent = agentOf("counter");

    const outcome = await output(agent, payload);

    expect(outcome.output?.payload).toEqual({ value: 2 });
    const records = await items(agent.journal());
    const received = records.filter((record) => record.kind === "InputReceived");
    expect(received).toHaveLength(1);
    expect(received[0]?.payload ?? null).toBeNull();
    expect(Buffer.from(received[0]?.payload_base64 ?? "", "base64")).toEqual(Buffer.from(payload));
  });

  test("a reply is accepted and emits", async () => {
    const agent = agentOf("clerk");
    const wait = payloadOf((await output(agent, { Ask: "sure?" })).output)["wait"] as string;

    const outcome = await agent.reply(wait, "yes", { wait: "output", waitTimeoutMs: LONG });

    expect(kindOf(outcome, "accepted").output?.payload).toEqual({ answered: "yes" });
  });

  test("a reply to a closed wait is WaitNotOpen", async () => {
    const agent = agentOf("clerk");
    const wait = payloadOf((await output(agent, { Ask: "sure?" })).output)["wait"] as string;
    const reply = () => agent.reply(wait, "yes", { wait: "processed", waitTimeoutMs: LONG });
    await reply();

    const closed = await failureOf(reply(), WaitNotOpen);

    expect(closed.status).toBe(409);
    expect(closed.afterRetry).toBe(false);
    expect(closed.idempotencyKey).toBeDefined();
  });

  test("erase, and a later send is pending and dead-lettered", async () => {
    const all = client();
    const agent = all.agent(env.types.sealed, randomUUID());
    await processed(agent, ADD_2);

    const erased = await agent.erase({ wait: "processed", waitTimeoutMs: LONG });
    const later = await agent.send(ADD_2, { wait: "processed", waitTimeoutMs: 3_000 });

    expect(kindOf(erased, "accepted").idempotencyKey).toBeUndefined();
    expect(kindOf(later, "pending").seq).toBeUndefined();
    await deadLetterOf(all.type(env.types.sealed), later);
  });

  test("regenerate on a type without a view is rejected", async () => {
    const agent = agentOf("counter");
    await processed(agent, ADD_2);

    // The counter has no conversation policy, so no generator: not `no_view`, which tests/send.rs
    // shows for a type that has one and no view yet.
    const refused = await failureOf(
      agent.regenerate({ wait: "processed", waitTimeoutMs: LONG }),
      Rejected,
    );

    expect(refused.reason).toBe("unknown_generator");
    expect(refused.idempotencyKey).toBeUndefined();
  });

  test("the outputs pager reads to the end in seq order", async () => {
    const agent = agentOf("counter");
    for (let n = 0; n < 7; n += 1) await output(agent, ADD_2);

    const found = await items(agent.outputs({ limit: 2 }));
    const pages = await items(agent.outputs({ limit: 2 }).pages());

    expect(found.map((item) => payloadOf(item)["value"])).toEqual([2, 4, 6, 8, 10, 12, 14]);
    const seqs = found.map((item) => item.seq);
    expect(seqs).toEqual([...seqs].sort((a, b) => a - b));
    expect(pages.every((page) => page.items.length <= 2)).toBe(true);
    expect(pages.flatMap((page) => page.items.map((item) => item.seq))).toEqual(seqs);
    expect(pages.at(-1)?.more).toBe(false);
  });

  test("a pager's cursor resumes after more is false", async () => {
    const agent = agentOf("counter");
    await output(agent, ADD_2);
    const pager = agent.outputs();
    expect(pager.cursor).toBeUndefined();
    expect(await items(pager)).toHaveLength(1);
    const cursor = pager.cursor;
    expect(cursor).toBeTruthy();

    await output(agent, ADD_2);

    const later = agent.outputs({ cursor });
    expect((await items(later)).map((item) => item.payload)).toEqual([{ value: 4 }]);
    expect(later.cursor).not.toBe(cursor);
  });

  test("the journal pager", async () => {
    const agent = agentOf("counter");
    for (let n = 0; n < 3; n += 1) await output(agent, ADD_2);

    const records = await items(agent.journal({ limit: 2 }));

    expect(records).toHaveLength((await items(agent.journal())).length);
    expect(records.length).toBeGreaterThanOrEqual(9);
    const first = records[0]!.seq;
    expect(records.map((record) => record.seq)).toEqual(records.map((_, n) => first + n));
    expect(records.filter((record) => record.kind === "InputReceived")).toHaveLength(3);
  });

  test("dead letters", async () => {
    const all = client();
    const agent = all.agent(env.types.sealed, randomUUID());
    await processed(agent, ADD_2);
    await agent.erase({ wait: "processed", waitTimeoutMs: LONG });
    const sent = [await agent.send(ADD_2), await agent.send(ADD_2)];

    for (const outcome of sent) {
      const letter = await deadLetterOf(all.type(env.types.sealed), outcome);
      expect(letter.reason).toBeTruthy();
    }
  });

  test("owners", async () => {
    const owners = await client().type(env.types.counter).owners();

    expect(owners.partitions).toBe(4);
    expect(owners.owners).not.toHaveLength(0);
    expect(new Set(owners.owners.map((owner) => owner.node_id))).toEqual(new Set(["sdk-env-node"]));
  });

  test("an agent id with a slash and unicode reaches the same agent", async () => {
    const id = `acct/1 ż?#%2F!'()*/${randomUUID()}`;
    const agent = agentOf("counter", id);
    await output(agent, ADD_2);
    await output(agent, ADD_2);

    const found = await items(agent.outputs());

    expect(found.map((item) => [item.agent_id, payloadOf(item)["value"]])).toEqual([
      [id, 2],
      [id, 4],
    ]);
  });

  test("the ids . and .. cannot be sent, and are refused", () => {
    // `fetch` resolves them, encoded or not; the Python SDK can send them.
    for (const id of [".", ".."]) {
      expect(() => client().agent(env.types.idle, id)).toThrow(RangeError);
    }
  });

  test("no token is unauthorized", async () => {
    const agent = agentOf("counter", randomUUID(), null);

    const sent = await failureOf(agent.send(ADD_2), Unauthorized);
    await failureOf(items(agent.outputs()), Unauthorized);

    expect(sent.status).toBe(401);
  });

  test("a sender token cannot read", async () => {
    await failureOf(items(agentOf("counter", randomUUID(), "sender").outputs()), Forbidden);
  });

  test("a token of another type is forbidden", async () => {
    // tests/send.rs, role_and_type_checks_on_every_write_route: 403, for a type it is not of,
    // served or not.
    const elsewhere = client("elsewhere");

    for (const type of [env.types.counter, "nothing"]) {
      await failureOf(elsewhere.agent(type, randomUUID()).send(ADD_2), Forbidden);
      await failureOf(elsewhere.type(type).owners(), Forbidden);
    }
  });

  test("an unknown type is not found", async () => {
    await failureOf(client().agent("nothing", randomUUID()).send(ADD_2), NotFound);
    await failureOf(client().type("nothing").owners(), NotFound);
  });

  test("an oversized body is PayloadTooLarge", async () => {
    // One byte over the limit: far over it, the gateway closes the connection while the body is
    // still being written, and the 413 can be lost.
    const sending = agentOf("counter").send(new Uint8Array(BODY_LIMIT + 1));

    const refused = await failureOf(sending, PayloadTooLarge);

    expect([refused.status, refused.maybeStored]).toEqual([413, false]);
  });

  test("a caller's abort rejects with AbortError and is not retried", async () => {
    const { client: all, requests } = counted();
    const abort = new AbortController();
    const sending = all
      .agent(env.types.idle, randomUUID())
      .send(ADD_2, { wait: "processed", waitTimeoutMs: LONG, signal: abort.signal });
    const failed = sending.catch((error: unknown) => error);
    await until(() => requests.length === 1);
    await sleep(100);

    abort.abort();

    const failure = (await failed) as Error;
    expect(failure).toBe(abort.signal.reason);
    expect(failure.name).toBe("AbortError");
    expect(requests).toHaveLength(1);
  });

  test("the SDK's timeout is a TransportError with maybeStored on send", async () => {
    let requests = 0;
    const silent: typeof fetch = (_, init) => {
      requests += 1;
      return new Promise((_, reject) => {
        init?.signal?.addEventListener("abort", () => reject(init.signal?.reason));
      });
    };
    const agent = client("all", { timeoutMs: 1, fetch: silent }).agent(
      env.types.counter,
      randomUUID(),
    );

    const failure = await failureOf(agent.send(ADD_2), TransportError);

    expect(failure.causeType).toBe("TimeoutError");
    expect(failure.maybeStored).toBe(true);
    expect(failure.idempotencyKey).toBeDefined();
    expect(requests).toBe(4);
  });

  test("a refused connection is retried until the gateway is back", async () => {
    const { client: all, requests } = counted("all", { maxRetries: 1_000 });
    const agent = all.agent(env.types.counter, randomUUID());
    let done = false;
    let sending: Promise<SendOutcome> | undefined;
    try {
      await env.stopGateway();
      sending = agent.send(ADD_2, { signal: AbortSignal.timeout(TEST_MS - 30_000) });
      void sending.then(
        () => (done = true),
        () => (done = true),
      );
      await until(() => requests.length >= 2);
      expect(done).toBe(false);
    } finally {
      await env.startGateway();
    }

    kindOf(await sending!, "stored");
  });

  test("a refused connection on erase is not retried and says maybeStored", async () => {
    const { client: all, requests } = counted();
    const agent = all.agent(env.types.sealed, randomUUID());
    let failure: TransportError | undefined;
    try {
      await env.stopGateway();
      failure = await failureOf(agent.erase(), TransportError);
      expect(await all.ready()).toBe(false);
    } finally {
      await env.startGateway();
    }

    expect(failure.maybeStored).toBe(true);
    expect(failure.causeType).toBe("TypeError");
    expect(failure.idempotencyKey).toBeUndefined();
    // One attempt of the erase, and one of `ready`.
    expect(requests).toHaveLength(2);
  });

  test("maxRetries of zero fails at once, and the send can be repeated with its key", async () => {
    const { client: all, requests } = counted("all", { maxRetries: 0 });
    const agent = all.agent(env.types.counter, randomUUID());
    let failure: TransportError | undefined;
    try {
      await env.stopGateway();
      failure = await failureOf(agent.send(ADD_2), TransportError);
    } finally {
      await env.startGateway();
    }
    expect(requests).toHaveLength(1);

    const key = failure.idempotencyKey;
    kindOf(await processed(agent, ADD_2, { idempotencyKey: key }), "accepted");
    kindOf(await processed(agent, ADD_2, { idempotencyKey: key }), "duplicate");
  });
});
