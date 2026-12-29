# truso: TypeScript client for the Truso gateway

Sends commands to Truso agents over the gateway's HTTP `/v1` API and reads what they put out. The client
is asynchronous only. It has no runtime dependency and uses the platform's `fetch`.

The version is `0.0.0` and the package is not published: install it from a checkout of the repository.

```sh
pnpm --dir sdks/typescript install
pnpm --dir sdks/typescript build
```

Then, in your project:

```sh
pnpm add /path/to/truso/sdks/typescript   # or: npm install /path/to/truso/sdks/typescript
```

It is an ES module with type declarations. Both commands link to the checkout, so build it first.
`package.json` asks for Node 20 or later. Only Node 24.18.0 ran the whole test suite. The development
tools need Node `^20.19.0` or `>=22.12.0`.

## Quickstart

The test environment `truso-sdk-env` starts a storage backend in a container, a node and a gateway.
It needs Docker and a Rust toolchain. It uses Kafka unless `TRUSO_TEST_STORAGE=postgres` is set.

In one terminal, from the repository root:

```sh
cargo run -p truso-sdk-env -- --listen 127.0.0.1:18080
```

When it is ready it prints one line of JSON with `base_url`, `types` and `tokens`; its logs go to
stderr. The tokens are made for this run. Keep the terminal open: the end of its input (Ctrl-D) stops
everything.

In another terminal, take the token `tokens.all` and the type name `types.counter` from that line:

```sh
export TRUSO_TOKEN='<tokens.all>'
export TRUSO_TYPE='<types.counter>'
node sdks/typescript/examples/quickstart.ts
```

The example is TypeScript and Node runs it directly. That needs a built package and a Node that strips
types without a flag: 22.18.0 or later on the 22 line, or 23.6.0 or later (run here on 24.18.0 only).

[`examples/quickstart.ts`](examples/quickstart.ts) sends three `Add` commands to one counter and
follows three outputs. It printed this:

```text
Accepted { partition: 3, offset: 0, kind: 'accepted', seq: 1 }
{ value: 1 }
Stored { partition: 3, offset: 1, kind: 'stored' }
Stored { partition: 3, offset: 2, kind: 'stored' }
3 { value: 1 }
6 { value: 2 }
9 { value: 3 }
```

The partition differs from run to run. The first line is an outcome: where the command is stored, and
the `seq` of its first journal record. The last three lines are each output's `seq` and payload; an
agent's outputs have increasing but not consecutive numbers.

## The client

The examples below continue one another. They expect the variables of the quickstart, and
`TRUSO_WAIT_TYPE` set to `types.clerk`.

```ts
import { Client } from "truso";

const url = process.env["TRUSO_URL"] ?? "http://127.0.0.1:18080";
const client = new Client(url, process.env["TRUSO_TOKEN"]);
const counter = process.env["TRUSO_TYPE"] ?? "counter";
const agent = client.agent(counter, "acct-1");
```

`new Client(baseUrl, token, options?)`. The token may be `undefined` for a gateway without
authentication; `null` from untyped code is the same. The base URL is `http://` or `https://`, a host
and optionally a path. One with an `@` anywhere, a query, a fragment, a backslash or whitespace is
refused with `RangeError`. There is nothing to close except the streams you open.

| Option | Default | Meaning |
|---|---|---|
| `timeoutMs` | 30000 | The longest one attempt of a call takes, the body included. A call that waits is given longer (see [Retries](#retries)) |
| `idleTimeoutMs` | 45000 | The longest a stream is silent before it reconnects |
| `maxRetries` | 3 | Retries of one call |
| `maxReconnects` | no limit | Reconnect attempts in a row, of a stream or a `follow()` |
| `fetch` | the global `fetch` | What is called instead. It must honour `init.signal` |

`client.agent(type, id)` and `client.type(type)` send nothing. A token needs the role of the call:
`send`, `reply`, `erase`, `read` (outputs, journal, streams) or `admin` (regenerate, dead letters,
owners). No role includes another.

Every method takes an optional `signal` in its options (see [Cancelling](#cancelling)).

### ready

```ts
console.log(await client.ready());
```

One `GET /readyz`, without the token and without retries. `false` if the gateway does not answer 200
or there is no answer.

### send

```ts
const outcome = await agent.send({ Add: { amount: 2 } }, { wait: "output", waitTimeoutMs: 10_000 });
if (outcome.kind === "accepted" && outcome.output !== undefined) {
  console.log(outcome.seq, outcome.output.payload);
}
```

`send(payload, { wait, waitTimeoutMs, idempotencyKey, signal })`. An `ArrayBuffer` or a view of one
(a `Uint8Array`, say) is sent as `application/octet-stream`, anything else as JSON. Without
`idempotencyKey` the client makes one with `crypto.randomUUID()`; the outcome holds it as
`idempotencyKey`. A given key is 1 to 256 visible ASCII characters, with spaces only inside.

| `wait` | The gateway answers when | Outcomes |
|---|---|---|
| `"stored"` (default) | the command is stored | `stored` |
| `"processed"` | the agent has decided | `accepted`, `duplicate`, `pending`, or a thrown `Rejected` |
| `"output"` | the agent's first output after the acceptance is stored | the same, with `accepted.output` |

`waitTimeoutMs` is how long the gateway waits: 30000 by default, and with the gateway's default
settings from 1 to 120000. A value that is not an integer throws `TypeError` and a negative one
`RangeError`, and nothing is sent. 0 and values above the maximum reach the gateway, which answers
`BadRequest`.

**What is not encoded as you might expect.** `TypeError`, and nothing is sent, for: `undefined`, a
function or a symbol anywhere except as an object property that is `undefined`; a `bigint`; `NaN` and
`Infinity`; a hole in an array; an invalid `Date`; a circular structure. Encoded without an error: an
object property that is `undefined` is dropped; a `Map` or a `Set` is sent as `{}`; `new Number(NaN)`
as `null`; a `SharedArrayBuffer` inside a JSON payload as `{}`.

### reply

An agent that waits for a person puts out `{"wait": <id>, "request": ...}`. The `clerk` type of the
test environment does.

```ts
import { WaitNotOpen } from "truso";

const clerk = client.agent(process.env["TRUSO_WAIT_TYPE"] ?? "clerk", "case-1");
const asked = await clerk.send({ Ask: "approve?" }, { wait: "output" });
if (asked.kind === "accepted" && asked.output !== undefined) {
  const { wait } = asked.output.payload as { wait: string };
  console.log(await clerk.reply(wait, "yes", { wait: "processed" }));
  try {
    await clerk.reply(wait, "yes", { wait: "processed" });
  } catch (error) {
    if (!(error instanceof WaitNotOpen)) throw error;
    console.log(error.status, error.afterRetry); // 409 false
  }
}
```

`reply(waitId, body, options)` takes the options of `send`. The body is JSON; bytes throw `TypeError`.
A reply to a wait that is closed throws `WaitNotOpen` when the call waits. With `wait: "stored"` it
resolves to `stored`, and you do not learn whether the wait was open.

### erase and regenerate

```ts
import { Rejected } from "truso";

try {
  await client.agent(counter, "acct-to-erase").erase({ wait: "processed" });
} catch (error) {
  if (!(error instanceof Rejected)) throw error;
  console.log(error.reason); // not_encrypted: the counter's data is not encrypted
}
try {
  await agent.regenerate({ wait: "processed" });
} catch (error) {
  if (!(error instanceof Rejected)) throw error;
  console.log(error.reason); // unknown_generator: the counter has no context view
}
```

`erase({ wait, waitTimeoutMs, signal })` orders the erase of the agent's data. Truso erases by
deleting an agent's encryption key, so it rejects the order for an unencrypted type like this one (the
`sealed` type of the test environment is an encrypted counter).
`regenerate({ generator, wait, waitTimeoutMs, signal })` orders a new context view. Neither takes a
key, and neither is repeated if it may have been stored. They put out nothing, so with
`wait: "output"` an `accepted` outcome has no output.

### outputs

```ts
const pager = agent.outputs({ limit: 50 });
for await (const output of pager) console.log(output.seq, output.payload);
const saved = pager.cursor;

for await (const page of agent.outputs({ cursor: saved }).pages()) {
  console.log(page.items.length, page.more);
}
```

`outputs({ cursor, limit, signal })`. Iterating reads page after page until the gateway says there is
no more for now; iterating again starts over from the given cursor. `pager.cursor` is the `next` of the
last page read, so it is past every item of that page even if you stopped in the middle of it. A cursor
is opaque. `limit` is the size of one page (the gateway's default is 100, its maximum 1000).

An `Output` has `agent_id`, `seq`, `partition`, `offset`, `codec` and `payload`; bytes that are not
JSON are in `payload_base64` instead. These are the wire's names; the objects are plain.

### journal

```ts
for await (const record of agent.journal()) console.log(record.seq, record.kind);
```

`journal({ cursor, limit, signal })`, a pager as above.

### Dead letters and owners

```ts
for await (const letter of client.type(counter).dead()) {
  console.log(letter.partition, letter.offset, letter.reason);
}

const owners = await client.type(counter).owners();
console.log(owners.partitions, owners.owners.map((owner) => owner.node_id));
```

## Outcomes

`send`, `reply`, `erase` and `regenerate` resolve to one of four classes, told apart by `kind`. All
have `partition`, `offset` and `idempotencyKey` (`undefined` for `erase` and `regenerate`).

| `kind` | Meaning | Also has |
|---|---|---|
| `stored` | stored; nothing was waited for | |
| `accepted` | the agent accepted it | `seq`, `output` (with `wait: "output"`, else `undefined`) |
| `duplicate` | the agent had already accepted a command with this key | `afterRetry`: this answered a retry. It carries no output; read the agent's outputs |
| `pending` | stored, and the wait ended without a result | `seq`, set if it was accepted and only the output is missing |

`pending` is not an error and is not retried. The command may still be processed, or have become a dead
letter.

With `wait: "output"`, the output is the agent's first one after the acceptance. If several callers
talk to one agent, it may belong to another command. An agent that puts out nothing for a command ends
the wait as `pending`.

`output` and `idempotencyKey` are getters: **`JSON.stringify(outcome)` and `{ ...outcome }` leave both
out.** Read them by name.

## Errors

Errors of a failed call derive from `TrusoError`. A caller's abort throws the signal's reason, not a
`TrusoError`.

The client itself checks the following. It throws `TypeError` or `RangeError`, whose message does not
quote the value, before anything is sent:

- an agent type, agent id or wait id that is not a string, is empty, is `.` or `..`, or is not valid
  Unicode;
- the base URL, the token, and the options `timeoutMs`, `idleTimeoutMs`, `maxRetries` and
  `maxReconnects` of a client;
- a payload or reply body that cannot be encoded (see [send](#send));
- an `idempotencyKey` that is not a string of 1 to 256 visible ASCII characters, with spaces only inside;
- a `waitTimeoutMs` that is not an integer or is negative;
- a `lastSeq` that is not an integer from 0 to 2^53 - 1.

`limit`, `cursor`, `generator`, `wait`, and a `waitTimeoutMs` of 0 or above the maximum are not checked:
they are sent as given, and the gateway answers a value it does not take with `BadRequest`. A
`generator` that the agent does not have is `Rejected`, if you wait for the agent's decision.

| Class | When |
|---|---|
| `BadRequest` | 400 `bad_request` |
| `Unauthorized` | 401 `unauthorized` |
| `Forbidden` | 403 `forbidden` |
| `NotFound` | 404 `not_found` |
| `WaitNotOpen` | 409 `wait_not_open`; `afterRetry` says it answered a retry, so an earlier attempt may have closed the wait |
| `PayloadTooLarge` | 413 `payload_too_large` |
| `Rejected` | 422 `rejected`: stored, and rejected. `reason`, `partition`, `offset` |
| `StorageFailed` | 500 `storage_error` |
| `Overloaded`, `NotReady` | 503; nothing was stored |
| `StorageUnavailable` | 503 `storage_unavailable` |
| `ApiError` | the base of the above; thrown itself for a code this version does not know |
| `TransportError` | no answer: the connection failed or timed out. `causeType` |
| `UnexpectedResponse` | an answer the client cannot read, from the gateway or a proxy. `status` |

Every `TrusoError` has `maybeStored` and `idempotencyKey`. `ApiError` also has `status`, `code`,
`gatewayMessage` and `retryAfterMs`.

**`TransportError` has no `cause`.** `causeType` is the `name` of what `fetch` threw, such as
`TypeError` or `TimeoutError`. The error itself may hold the URL or headers, so it is not kept, and the
network detail (`ECONNREFUSED`, say) is lost.

**`maybeStored` is true when the command may have been stored although the call failed.** It is true
on `send`, `reply`, `erase` and `regenerate` after a transport error, after a 5xx other than
`not_ready` and `overloaded`, and after an unreadable answer that is not a 4xx. It stays true when a
later attempt of the same call fails differently. It is always false for reads.

`false` does not mean that nothing was stored. The command of a `Rejected` was stored, and so was the
reply of a `WaitNotOpen`: the agent decided on them, and the error says so by its class. `maybeStored`
is false on both unless an earlier attempt of the call may have stored it.

**`idempotencyKey` is the key of the `send` or `reply` that failed**, the one you gave or the one the
client made; `undefined` for every other call. To repeat the command, send it with that key: without
it, the repeat is a second command, and both may be applied.

```ts
import { TrusoError } from "truso";

const command = { Add: { amount: 1 } };
try {
  await agent.send(command);
} catch (error) {
  if (!(error instanceof TrusoError && error.maybeStored)) throw error;
  if (error.idempotencyKey === undefined) throw error;
  await agent.send(command, { idempotencyKey: error.idempotencyKey });
}
```

The dedupe window bounds this too (see [Limits](#limits)).

## Retries

A call is retried at most `maxRetries` times (3 by default). The delay is random between zero and
100 ms, doubling up to 5 s. On the gateway's 503 answers a `Retry-After` header of seconds replaces it,
capped at 30 s; a date is not read.

| Failure | reads, `send`, `reply` | `erase`, `regenerate` |
|---|---|---|
| 503 `not_ready`, `overloaded` (nothing was stored) | retried | retried |
| transport error or timeout | retried | not retried |
| 503 `storage_unavailable` | retried | not retried |
| 502, 503 or 504 without the gateway's error body (a proxy's) | retried | not retried |
| any other answer, including 500 | not retried | not retried |

Every retry of one `send` or `reply` carries the same `Idempotency-Key`, so the agent applies the
command once. That protection has limits (see [Limits](#limits)); set `maxRetries: 0` where they matter.

`timeoutMs` limits one attempt. A call with `wait: "processed"` or `"output"` uses 30000 +
`waitTimeoutMs` (30000 if unset) + 5000, or `timeoutMs` if that is longer. Nothing limits all the
attempts together; pass `signal: AbortSignal.timeout(ms)` for that.

## Streams and follow

### follow

```ts
await agent.send({ Add: { amount: 1 } }, { wait: "output" });
let count = 0;
for await (const output of agent.follow()) {
  console.log(output.seq, output.payload);
  if (++count === 2) break;
}
```

`follow({ cursor, signal })` yields the outputs the gateway still holds after `cursor`, then each new
one, in the order of `seq` and each once, across pages, reconnects and gaps. It pages through what is
stored, then reads the stream, and pages again when the stream reports a gap.

It runs until you leave the loop, abort it, or it fails: the loop above would block if the agent had
only one output. A 500 or a 4xx ends it. On Kafka the gateway answers a listing with 500 also for a
passing error, so a long-running reader should expect it and start again.

### stream

```ts
import { isGap } from "truso";

const first = await agent.send({ Add: { amount: 1 } }, { wait: "output" });
await agent.send({ Add: { amount: 1 } }, { wait: "output" });
if (first.kind === "accepted" && first.output !== undefined) {
  for await (const item of agent.stream({ lastSeq: first.output.seq })) {
    if (isGap(item)) console.log("outputs may have been left out");
    else {
      console.log(item.seq, item.payload);
      break;
    }
  }
}
```

`stream({ lastSeq, signal })` yields the outputs as they are made, and `Gap` items (`isGap`). With
`lastSeq`, it first replays the later ones from the gateway's window (by default 10,000 records or
60 s), but only if the window still holds an output of this agent at or below `lastSeq`. Otherwise it
yields a `Gap` and replays nothing, even if the window holds later outputs; use `follow()` to read them.
The window is in memory and a new gateway's starts empty, so after a gateway restart expect a `Gap`,
also when nothing was left out. It reconnects the same way, after the last output it yielded. `stream()`
does not fill a gap; `follow()` does.

The stream of a type, `client.type(name).stream({ signal })`, takes no `lastSeq` and cannot be
resumed: after a reconnect it yields a `Gap`, and what was made in between is not delivered. It is best
effort.

```ts
async function watch(signal: AbortSignal): Promise<void> {
  for await (const item of client.type(counter).stream({ signal })) {
    console.log(isGap(item) ? "gap" : item.seq);
  }
}
```

A stream connects when it is first read, so outputs made before that are not in it (except those that
`lastSeq` replays). After `idleTimeoutMs` (45 s) without a byte it reconnects. Reconnects back off from
100 ms to 5 s and are unlimited unless `maxReconnects` sets a limit on attempts in a row without an
event (for `follow()`, without an event or a page). An answer that a retry cannot help, such as 401,
403, 404 or 500, ends the stream at once.

With `maxReconnects` set, a quiet stream that a proxy closes regularly fails once the limit is reached,
unless the gateway answers a reconnect with a gap: a gap is an event, and the gateway's heartbeat
comments are not.

`stream()` and `follow()` return an `ItemStream<T>`: an async iterator that always has `return()`, so
`await stream.return()` closes it. A stream stays open until the loop is left (`break`, `return()`), its
`signal` aborts, or it fails. One that is merely dropped, after calls of `next()`, is not closed.

## Cancelling

```ts
const stop = new AbortController();
setTimeout(() => stop.abort(), 500);
try {
  for await (const output of agent.follow({ signal: stop.signal })) console.log(output.seq);
} catch (error) {
  if (error !== stop.signal.reason) throw error;
  console.log("stopped");
}
```

Aborting `signal` rejects the call, or the stream's pending `next()`, with the signal's reason. It is
not retried. The reason is passed on unchanged, so **it carries no `idempotencyKey` and no
`maybeStored`**, even if a command was already sent and may still be stored. If you may need to repeat a
command after an abort, pass your own `idempotencyKey`.

A pager looks at its `signal` when it fetches a page, not between the items of a page.

## In a browser

The package was not run in a browser. From the code and the gateway:

- The gateway sends no CORS headers, so a page needs a proxy on its own origin. The base URL must be
  absolute, such as `` `${location.origin}/truso` ``.
- The page holds the token. Anyone who can use the page can read it.
- `send` and `reply` call `crypto.randomUUID()`, which browsers offer only in a secure context (not
  verified here); pass `idempotencyKey` elsewhere.
- The client sets `User-Agent`; expect a browser to drop it (not verified).
- A browser limits the connections to one origin over HTTP/1.1, and each open stream holds one (not
  verified here).

## What the client keeps out of logs

The client logs nothing. The `message`, `stack`, `toString()`, `JSON.stringify` and `util.inspect`
output of its errors, and `String`, `JSON.stringify` and `util.inspect` of the client, its handles,
pagers, streams and outcomes, show no token, payload, agent id, wait id, key or cursor in the cases the
tests provoke.

**The data you are handed is different.** Outputs, journal records, dead letters, pages and owners are
plain objects:

- In Node, `console.log` and `util.inspect` of them show only harmless fields, such as `seq`,
  `partition` and `offset`.
- `JSON.stringify`, a browser console, a spread copy (`{ ...output }`), `structuredClone` and
  `util.inspect` with `customInspect: false` show everything.
- A `payload` printed on its own shows itself.
- `util.inspect` with `getters: true` and `showHidden: true` calls the getters: an outcome then shows its
  key, and an error its key, `gatewayMessage` and `reason`.

Do not log them.

## Limits

The package is not published, its version is `0.0.0`, and there is no synchronous API.

Node:

- **On macOS an affected Node can end the process with an uncaught `setTypeOfService EINVAL`** around
  connection resets. It is thrown from a socket callback, so no `try` catches it, and the client has no
  workaround. It is [nodejs/undici#5544](https://github.com/nodejs/undici/issues/5544), fixed by #5547
  and backported to undici 7.x by #6076 (merged 2026-10-27). Node 24.18.0 bundles undici 7.28.0 and is
  affected: seen here in 2 of 20 Kafka runs of one test that restarts the gateway. Which release first
  has the fix was not checked. Use a Node whose undici has it, or pass another `fetch`.
- Node's `fetch` has its own limit of 300 s for the response headers and between two pieces of a body
  (undici's documented default, not measured here). A longer `timeoutMs` or `idleTimeoutMs` needs a
  `fetch` that allows it.
- `fetch` refuses some ports, 10080 among them; the call fails with `TransportError`.
- A custom `fetch` that ignores `init.signal` makes calls and streams hang: no timeout or abort ends
  them.
- `NODE_DEBUG=fetch` or `NODE_DEBUG=undici` makes Node print every request's URL, with agent ids and
  wait ids. Proxy logs can hold them too.

Types and ids:

- Agent types, agent ids and wait ids of `.` or `..` cannot be addressed (`RangeError`): a URL resolves
  them away.
- Numbers are JavaScript numbers. An integer above 2^53 - 1 loses precision when an answer is parsed,
  payloads included, and was rounded already before you send it. This also holds for `seq`, `offset`
  and `partition`.
- The exported type `Blob` (a payload held in the blob store) shadows the global `Blob` in a module that
  imports it by that name.

Delivery and dedupe:

- A repeat of an idempotency key is recognised only within the agent's dedupe window (by default 24
  hours and 1024 ids). A type with `DEDUPE_MAX_IDS = 0` recognises none.
- A rejected command is not remembered: a repeat is decided again.
- With `wait: "stored"` the answer never says `duplicate` or `Rejected`, also on a retry.
- `wait: "output"` gives the first output after the acceptance, not necessarily this command's.
- A `duplicate` carries no output.
- A repeated reply, once the wait is closed, is answered `WaitNotOpen`, not `duplicate`, when the call
  waits. With `wait: "stored"` it resolves to `stored`.
- `erase` and `regenerate` are not repeated after a failure that may have stored the order.

Streams:

- With the default, no `maxReconnects`, a wrong host or a gateway that never returns makes `stream()`
  and `follow()` wait for ever without an error. Abort the `signal`, or set a limit.
- With `maxReconnects`, `follow()` applies the limit to its page reads too (not `maxRetries`).
- The stream of a type is best effort.
- `follow()` holds its stream while it reads pages, so it can use two connections. 110 open streams did
  not block a `send` with Node 24's `fetch` (against a stand-in server).
- `follow()` cannot be resumed by another process, as it does not expose its cursor. To keep your place,
  read `outputs({ cursor: saved }).pages()`, save `pager.cursor` after you have handled a page, and drop
  outputs whose `seq` is not above the last one you handled: after a crash the last page is read again.
- `follow({ cursor })` may repeat an output from before the cursor, if nothing is stored after the
  cursor yet and the gateway's stream lags behind storage. This was found by reading the code and has
  not been reproduced.
- On Kafka the outputs topic follows the broker's retention. Outputs that expired before they were read
  are missing and are not reported.

Transport and errors:

- A body far over the gateway's limit can end as `TransportError` with `maybeStored: true` instead of
  `PayloadTooLarge`, after it was sent again on every retry.
- `maybeStored` is true after every transport error of a mutating call, also when the connection was
  never made and nothing can have been sent: `fetch` does not tell. `erase` and `regenerate` are not
  repeated then either.
- The gateway speaks plain HTTP; TLS is a proxy's job.
- On Kafka the gateway answers a listing with 500 also for a passing error, which is not retried.

## What was verified

Local runs on 2026-12-29 on one macOS machine with Node 24.18.0 and pnpm 10.28.2, at commit `a270a18`
plus this file. Rows marked (1) were run at the earlier commit `b2fe0fc` and not repeated. No CI run
exists. The probes are throwaway scripts that are not in the repository.

| Claim | How | Where |
|---|---|---|
| The whole suite passes: 619 tests | `pnpm test` (integration tests on Kafka), 45 s | `tests/` |
| The integration tests pass on both backends: 52 tests each | `TRUSO_TEST_STORAGE=postgres pnpm test:integration`, 17 s; `=kafka`, 46 s | `tests/integration/` |
| Types (the tests included), formatting and the build | `pnpm typecheck`, `pnpm format:check`, `pnpm build` | |
| `pnpm add` and `npm install` of the directory give an importable package | run into two empty projects, `--offline` (1) | a probe |
| The quickstart's output | run on PostgreSQL and on Kafka; once with the commands of this file (port 18080), on Kafka, which gave the output above (1) | `examples/quickstart.ts` |
| The code examples of this README type-check and run | the `ts` blocks joined in order, `tsc --strict`, then run on both backends; `watch` was called by the harness | this file |
| Which Node runs TypeScript without a flag | the change history in Node's `doc/api/typescript.md`: "enabled by default" since v22.18.0 and v23.6.0; only 24.18.0 was run | [Node documentation](https://github.com/nodejs/node/blob/main/doc/api/typescript.md) |
| What the client checks before sending | unit tests | `tests/unit/core.test.ts`, `client.test.ts`, `stream_client.test.ts` |
| `BadRequest` for a bad `limit`, `cursor`, `wait`, an empty `generator`, a `waitTimeoutMs` of 0 or 120001; an unknown `generator` is `Rejected` with `wait: "processed"` and `stored` without | probe against the test environment, both backends | a probe |
| `stream()` and `follow()` return an `ItemStream`; the item types; every error has `maybeStored` | type tests, checked by `pnpm typecheck` | `tests/unit/types.test.ts`, `errors.test.ts` |
| Repeating a command by `maybeStored`, as in the example | unit test | `a command that may be stored can be repeated by maybeStored` |
| With `maxReconnects`, a quiet stream that is closed again and again fails, and a gap restarts the count | unit tests; when the gateway answers with a gap was read in its code | `tests/unit/stream_client.test.ts`, `truso-gateway/src/hub.rs` |
| Every operation of the gateway's document has a method; generated types match it | tests | `tests/contract.test.ts` |
| Send with each wait mode, reply, pagers, owners, dead letters, the roles tried | tests against a real gateway and node | `tests/integration/calls.test.ts` |
| Sends with retries through gateway and node restarts are applied once | 8 agents, 50 increments each; answers cut in a `fetch` wrapper, not on the socket | `sends with retries through restarts are applied once` |
| `erase` and `regenerate` are not repeated after a cut answer; a repeated reply raises `WaitNotOpen` with `afterRetry` | tests | `tests/integration/promises.test.ts` |
| What is retried, backoff, `Retry-After`, proxy 502/503/504, `maybeStored`, the key on errors | unit tests | `tests/unit/retry.test.ts`, `client.test.ts`, `errors.test.ts` |
| `follow()` yields each output once, in order, across restarts and gaps | test against a real gateway with a window of 5 records; with a bug planted at the hand-over from pages to stream (no `Last-Event-ID`), this integration test failed in 9 of 10 runs on PostgreSQL and 8 of 10 on Kafka, measured when it was written; a unit test pins the same case in every run | `follow is complete under restart and gap`; unit: `follow pages, then streams, and drops repeats` |
| `stream()` resumes or reports a gap | tests against a real gateway | `tests/integration/streams.test.ts` |
| Idle timeout, reconnects, closing and aborting streams | unit tests | `tests/unit/stream_client.test.ts` |
| No token, payload, id or key in errors and SDK objects, over the cases the test provokes | test | `token never appears` |
| What printing and copying the handed-out data shows | unit tests; `getters`, `showHidden` and `customInspect` by a probe (1) | `tests/unit/printing.test.ts` |
| What is refused or silently altered in a payload; integers above 2^53 - 1; `.` and `..`; refused base URLs; port 10080; no key on an abort | unit tests, and probes (1) | `tests/unit/core.test.ts`, `client.test.ts` |
| A custom `fetch` that ignores its signal hangs a call and a stream; a wrong host is retried without an error | probe: still pending after 3 s and 4 s (1) | a probe |
| `NODE_DEBUG=fetch` and `=undici` print the URL with the agent id | probe against the test environment (PostgreSQL) (1) | a probe |
| 110 open streams do not block a `send` | test against a stand-in server | `open streams do not block a send` |
| A large body can lose its 413 | 20 sends each, `maxRetries: 0`, one run (1). Kafka: 2 MiB, 7 `TransportError`; 4 MiB, 10. PostgreSQL: 17 MiB, 0; 24 MiB, 5; 64 MiB, 3. The rest were `PayloadTooLarge` | a probe |
| The undici crash | in earlier runs of this test on this branch, 2 of 20 on Kafka, and in none of the runs of the first two rows | `follow is complete under restart and gap` |
| Roles of each route; `timeoutMs` range of the gateway; gateway defaults (window, page limits); no CORS; plain HTTP | read in the code | `truso-gateway/src/` |
| Dedupe window defaults; rejected commands are not remembered; a gateway restart empties the window | read in the code, not tested by this package | `truso-core/src/agent.rs`, `truso-gateway/src/hub.rs` |
| Kafka retention of outputs; 500 on Kafka listings; repeat in `follow({ cursor })` | read in the code, not observed | `truso-kafka/src/`, `src/follow.ts` |
| Node's 300 s limits | undici's documentation, not measured | |

Not run: a browser; Node 20 (Node 22 and 23 ran the unit tests of an earlier commit only, `d52e26a`);
Windows or Linux; HTTPS or a proxy; HTTP/2; Redpanda; the quickstart against a `truso gateway` started
by hand instead of `truso-sdk-env`; more than one gateway; throughput, latency and memory.
