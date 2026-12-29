// A real gateway and node, from the `truso-sdk-env` binary (`crates/truso-sdk-env`).
//
// Build it with `cargo build -p truso-sdk-env`, or name it in `TRUSO_SDK_ENV`. It needs Docker,
// and `TRUSO_TEST_STORAGE` selects the storage backend. A test file uses one of its own:
//
//   const BINARY = sdkEnvBinary();
//   describe.skipIf(BINARY === undefined)("...", () => {
//     let env: Env;
//     beforeAll(async () => { env = await startEnv(); }, START_HOOK_MS);
//     afterAll(async () => env?.close(), CLOSE_HOOK_MS);
//   });
import { type ChildProcessWithoutNullStreams, spawn } from "node:child_process";
import { randomInt } from "node:crypto";
import { statSync } from "node:fs";
import { createServer } from "node:net";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const PACKAGE = fileURLToPath(new URL("../..", import.meta.url));
const DEFAULT_BINARY = resolve(PACKAGE, "../../target/debug/truso-sdk-env");

/** The largest body the gateway takes: the backend's record limit less its headroom. */
export const BODY_LIMIT =
  (process.env["TRUSO_TEST_STORAGE"] === "postgres" ? 16 * 1024 * 1024 : 1_000_000) - 4_096;

// The first run pulls and starts a container.
const READY_MS = 300_000;
// The environment gives a start or a stop of the node or the gateway 150 s.
const COMMAND_MS = 200_000;
// What it takes to stop the node and the gateway and remove the container.
const EXIT_MS = 60_000;

/** For the hook that calls {@link startEnv}. */
export const START_HOOK_MS = READY_MS + EXIT_MS + 10_000;
/** For the hook that calls {@link Env.close}. */
export const CLOSE_HOOK_MS = EXIT_MS + 30_000;

export interface Env {
  baseUrl: string;
  /** The names of the agent types. */
  types: { counter: string; sealed: string; clerk: string; idle: string };
  /** Bearer tokens by what they may do. */
  tokens: { all: string; sender: string; reader: string; elsewhere: string };
  stopGateway(): Promise<void>;
  startGateway(): Promise<void>;
  stopNode(): Promise<void>;
  startNode(): Promise<void>;
  /** Ends the process, and kills it if that does not. */
  close(): Promise<void>;
}

const isFile = (path: string): boolean =>
  statSync(path, { throwIfNoEntry: false })?.isFile() === true;

/**
 * The binary to run, or `undefined` to skip the tests, which is said on stderr. Throws if
 * `TRUSO_SDK_ENV` names a file that is not there.
 */
export function sdkEnvBinary(): string | undefined {
  const named = process.env["TRUSO_SDK_ENV"];
  if (named !== undefined) {
    if (!isFile(named)) throw new Error(`TRUSO_SDK_ENV names ${named}, which is not a file`);
    return resolve(named);
  }
  if (isFile(DEFAULT_BINARY)) return DEFAULT_BINARY;
  console.warn(`SKIPPED: ${DEFAULT_BINARY} is missing: run \`cargo build -p truso-sdk-env\``);
  return undefined;
}

const listens = (port: number): Promise<boolean> =>
  new Promise((done) => {
    const probe = createServer();
    probe.once("error", () => done(false));
    probe.listen(port, "127.0.0.1", () => probe.close(() => done(true)));
  });

/**
 * A port free now, outside the range outgoing connections are given ports from: a restart frees
 * the port for a moment, and one of those could then take it.
 */
async function freePort(): Promise<number> {
  for (let tries = 0; tries < 200; tries += 1) {
    const port = randomInt(10_000, 30_000);
    // `fetch` refuses to connect to 10080.
    if (port !== 10_080 && (await listens(port))) return port;
  }
  throw new Error("no free port");
}

/** The lines of the child's stdout, one at a time and each with a deadline. */
class Lines {
  #child: ChildProcessWithoutNullStreams;
  #lines: string[] = [];
  #ended: string | undefined;
  #stderr = "";
  #arrived: () => void = () => {};

  constructor(child: ChildProcessWithoutNullStreams) {
    this.#child = child;
    child.stderr.setEncoding("utf-8");
    child.stderr.on("data", (text: string) => {
      this.#stderr = (this.#stderr + text).slice(-4_000);
    });
    const reader = createInterface({ input: child.stdout });
    reader.on("line", (line) => {
      this.#lines.push(line);
      this.#arrived();
    });
    const end = (why: string): void => {
      this.#ended ??= why;
      this.#arrived();
    };
    child.on("error", (error) => end(error.message));
    // After `close` and not `exit`, all of stdout and stderr has been read.
    child.on("close", (code, signal) => end(`it ended with ${signal ?? code}`));
    // A write to a child that has gone is reported by `close`.
    child.stdin.on("error", () => {});
  }

  async next(ms: number): Promise<{ [name: string]: unknown }> {
    const deadline = Date.now() + ms;
    while (this.#lines.length === 0 && this.#ended === undefined && Date.now() < deadline) {
      let timer: NodeJS.Timeout | undefined;
      await new Promise<void>((done) => {
        this.#arrived = done;
        timer = setTimeout(done, deadline - Date.now());
      });
      clearTimeout(timer);
    }
    const line = this.#lines.shift();
    if (line === undefined) {
      const why = this.#ended ?? `no line in ${ms} ms`;
      throw new Error(`truso-sdk-env gave no answer (${why}); its stderr ends:\n${this.#stderr}`);
    }
    return JSON.parse(line) as { [name: string]: unknown };
  }

  /** Resolves when the child has ended. */
  async exit(ms: number): Promise<void> {
    if (this.#child.exitCode !== null || this.#child.signalCode !== null) return;
    let timer: NodeJS.Timeout | undefined;
    await new Promise<void>((done) => {
      this.#child.once("exit", () => done());
      timer = setTimeout(done, ms);
    });
    clearTimeout(timer);
  }
}

export async function startEnv(args: string[] = []): Promise<Env> {
  const binary = sdkEnvBinary();
  if (binary === undefined) throw new Error("there is no truso-sdk-env binary");
  const listen = `127.0.0.1:${await freePort()}`;
  const child = spawn(binary, ["--listen", listen, ...args], { stdio: "pipe" });
  // It also ends on the end of its stdin, which covers a test process that is killed.
  const terminate = (): void => void child.kill("SIGTERM");
  process.once("exit", terminate);
  const lines = new Lines(child);

  const close = async (): Promise<void> => {
    child.stdin.end();
    await lines.exit(EXIT_MS);
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await lines.exit(EXIT_MS);
    }
    process.removeListener("exit", terminate);
  };

  let ready: { [name: string]: unknown };
  try {
    ready = await lines.next(READY_MS);
  } catch (error) {
    // While it starts it does not read stdin.
    child.kill("SIGTERM");
    await close();
    throw error;
  }

  // One command at a time: each is answered by the next line. After a failure the answer that
  // was due may still come, and would be read as that of the next command.
  let broken: unknown;
  const tell = async (command: string, expected: string): Promise<void> => {
    if (broken !== undefined) throw broken;
    try {
      child.stdin.write(`${command}\n`);
      const answer = await lines.next(COMMAND_MS);
      if (answer["event"] !== expected) {
        throw new Error(`${command} was answered ${JSON.stringify(answer)}`);
      }
    } catch (error) {
      broken = error;
      throw error;
    }
  };

  return {
    baseUrl: ready["base_url"] as string,
    types: ready["types"] as Env["types"],
    tokens: ready["tokens"] as Env["tokens"],
    stopGateway: () => tell("stop-gateway", "gateway-stopped"),
    startGateway: () => tell("start-gateway", "ready"),
    stopNode: () => tell("stop-node", "node-stopped"),
    startNode: () => tell("start-node", "node-started"),
    close,
  };
}
