// Waits that fail a test instead of hanging it.
import type { ItemStream } from "../src/index.js";

export const WAIT_MS = 60_000;

export async function within<T>(promise: Promise<T>, ms = WAIT_MS, what = "it"): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out: ${what}`)), ms);
  });
  try {
    return await Promise.race([promise, late]);
  } finally {
    clearTimeout(timer);
  }
}

export const pull = <T>(items: AsyncIterator<T>, ms = WAIT_MS): Promise<IteratorResult<T>> =>
  within(items.next(), ms, "the next item of a stream");

/** The next item, which there has to be. */
export async function next<T>(items: AsyncIterator<T>, ms = WAIT_MS): Promise<T> {
  const result = await pull(items, ms);
  if (result.done === true) throw new Error("the stream ended");
  return result.value;
}

export async function take<T>(items: AsyncIterator<T>, count: number): Promise<T[]> {
  const got: T[] = [];
  while (got.length < count) got.push(await next(items));
  return got;
}

export async function close(items: ItemStream<unknown>): Promise<void> {
  await within(items.return(), WAIT_MS, "closing a stream");
}

export const sleep = (ms: number): Promise<void> => new Promise((done) => setTimeout(done, ms));

export async function until(condition: () => boolean, ms = WAIT_MS): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("timed out: it did not happen");
    await sleep(10);
  }
}
