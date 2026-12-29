// The handle of `truso-sdk-env`, against a script in its place.
import { chmod, mkdtemp, rmdir, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test, vi } from "vitest";
import { startEnv } from "../integration/env.js";
import { within } from "../bounded.js";

test("after a failed command every later one fails at once with the first error", async () => {
  const work = await mkdtemp(join(tmpdir(), "truso-env-"));
  const script = join(work, "env.sh");
  // The first command is answered wrongly; the answer to it that was due comes as the second's.
  await writeFile(
    script,
    '#!/bin/sh\necho \'{"base_url":"u","types":{},"tokens":{}}\'\n' +
      'read a; echo \'{"event":"wrong"}\'\nread b; echo \'{"event":"ready"}\'\n' +
      "cat >/dev/null\n",
  );
  await chmod(script, 0o700);
  vi.stubEnv("TRUSO_SDK_ENV", script);
  try {
    const env = await within(startEnv(), 10_000);
    try {
      const failure = await within(
        env.stopGateway().catch((error: unknown) => error),
        10_000,
      );
      expect(failure).toBeInstanceOf(Error);

      await expect(within(env.startGateway(), 10_000)).rejects.toBe(failure);
    } finally {
      await within(env.close(), 30_000);
    }
  } finally {
    vi.unstubAllEnvs();
    await unlink(script);
    await rmdir(work);
  }
});
