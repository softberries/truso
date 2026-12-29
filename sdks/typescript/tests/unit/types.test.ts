// What the types of the client promise. `pnpm typecheck` checks them; running this file only shows
// that the calls exist.
import { expect, expectTypeOf, test } from "vitest";
import { Client, type Gap, type ItemStream, type Output, TrusoError } from "../../src/index.js";

const client = new Client("http://g", undefined, {
  fetch: () => Promise.reject(new Error("nothing is to be asked")),
});
const agent = client.agent("t", "a");

/** Read by the type checker only. */
async function reads(): Promise<void> {
  for await (const output of agent.follow()) expectTypeOf(output).toEqualTypeOf<Output>();
  for await (const item of agent.stream()) expectTypeOf(item).toEqualTypeOf<Output | Gap>();
  for await (const item of client.type("t").stream()) {
    expectTypeOf(item).toEqualTypeOf<Output | Gap>();
  }

  const { value } = await agent.follow().next();
  expectTypeOf(value).not.toBeAny();
  expectTypeOf(value).toEqualTypeOf<Output | undefined>();
  const result = await agent.stream().next();
  if (result.done !== true) expectTypeOf(result.value).toEqualTypeOf<Output | Gap>();
  else expectTypeOf(result.value).toEqualTypeOf<undefined>();
}

test("a stream has the type of its items and is closed by return() without a check", async () => {
  expectTypeOf(reads).returns.resolves.toBeVoid();
  expectTypeOf(agent.follow()).toEqualTypeOf<ItemStream<Output>>();
  expectTypeOf(agent.stream()).toEqualTypeOf<ItemStream<Output | Gap>>();
  expectTypeOf(client.type("t").stream()).toEqualTypeOf<ItemStream<Output | Gap>>();
  // Whatever takes a standard iterator takes a stream.
  const standard: AsyncIterableIterator<Output> = agent.follow();
  expect(standard[Symbol.asyncIterator]()).toBe(standard);

  for (const stream of [agent.follow(), agent.stream(), client.type("t").stream()]) {
    expect(await stream.return()).toEqual({ done: true, value: undefined });
    expect(await stream.next()).toEqual({ done: true, value: undefined });
  }
});

test("a TrusoError has maybeStored and idempotencyKey without a look at its class", () => {
  const error: unknown = new TrusoError("m");
  if (!(error instanceof TrusoError)) throw new Error("it is one");

  expectTypeOf(error.maybeStored).toEqualTypeOf<boolean>();
  expectTypeOf(error.idempotencyKey).toEqualTypeOf<string | undefined>();
  expect([error.maybeStored, error.idempotencyKey]).toEqual([false, undefined]);
});
