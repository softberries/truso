# truso: Python client for the Truso gateway

Sends commands to Truso agents over the gateway's HTTP `/v1` API and reads what they put out. It has a
synchronous client (`truso.Client`) and an asyncio one (`truso.AsyncClient`) with the same methods.

It needs Python 3.10 or later and depends on `httpx` (0.26 to 0.29) and `pydantic` 2. The version is `0.0.0` and the
package is not published: install it from a checkout of the repository.

```sh
uv pip install ./sdks/python
```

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
uv run --project sdks/python python sdks/python/examples/quickstart.py
```

[`examples/quickstart.py`](examples/quickstart.py) sends three `Add` commands to one counter and
follows three outputs. It printed this:

```text
Accepted(partition=2, offset=0, seq=1)
{'value': 1}
Stored(partition=2, offset=1)
Stored(partition=2, offset=2)
3 {'value': 1}
6 {'value': 2}
9 {'value': 3}
```

The partition differs from run to run. The first line is an outcome: where the command is stored, and
the `seq` of its first journal record. The last three lines are each output's `seq` and payload; an
agent's outputs have increasing but not consecutive numbers.

## The client

The examples below continue one another. They expect the variables of the quickstart.

```python
import os

import truso

url = os.environ.get("TRUSO_URL", "http://127.0.0.1:18080")
client = truso.Client(url, os.environ["TRUSO_TOKEN"])
counter = os.environ.get("TRUSO_TYPE", "counter")
agent = client.agent(counter, "acct-1")
```

`Client(base_url, token, *, timeout=30.0, max_retries=3, max_reconnects=None, http=None)`.
`token` may be `None` for a gateway without authentication. `base_url` is `http://` or `https://`, a
host and optionally a path; one with an `@` (a user or password), a query or a fragment is refused.
Close the client with `close()` or use it as a context manager.

An `httpx.Client` passed as `http` is used and not closed. Its connection pool must be large enough: one
connection for each open `stream()`, two for each `follow()` (it reads pages while it holds its stream) and
one for each call made at the same time. `httpx` allows 100 by default; when they are taken, a call waits
for one and then fails with `TransportError` (`cause_type` `PoolTimeout`), and a stream waits and tries
again. The client the SDK makes itself has no limit.

`client.agent(type, id)` and `client.type(type)` send nothing. A token needs the role of the call:
`send`, `reply`, `erase`, `read` (outputs, journal, streams) or `admin` (regenerate, dead letters,
owners). No role includes another.

### ready

```python
print(client.ready())
```

One `GET /readyz`, without the token and without retries. `False` if the gateway does not answer 200.

### send

```python
outcome = agent.send({"Add": {"amount": 2}}, wait="output", timeout_ms=10_000)
if isinstance(outcome, truso.Accepted) and outcome.output is not None:
    print(outcome.seq, outcome.output.payload)
```

`send(payload, *, wait="stored", timeout_ms=None, idempotency_key=None)`. `bytes`, `bytearray` and
`memoryview` are sent as `application/octet-stream`, anything else as JSON. A value that is not JSON
raises `TypeError`. Without `idempotency_key` a random UUID4 is used; the outcome holds it as
`idempotency_key`.

| `wait` | The gateway answers when | Outcomes |
|---|---|---|
| `"stored"` | the command is stored | `Stored` |
| `"processed"` | the agent has decided | `Accepted`, `Duplicate`, `Pending`, or raises `Rejected` |
| `"output"` | the agent's first output after the acceptance is stored | the same, and `Accepted.output` |

`timeout_ms` is how long the gateway waits: 30 000 by default, and with the gateway's default settings
from 1 to 120 000. The client raises `TypeError` for a value that is not an `int` (a `bool` neither) and
`ValueError` for a negative one, and sends nothing. 0 and values above the maximum reach the gateway,
which answers `BadRequest`.

### reply

An agent that waits for a person puts out `{"wait": <id>, "request": ...}`. The `clerk` type of the
test environment does: take its name from `types.clerk` and set `TRUSO_WAIT_TYPE`.

```python
clerk = client.agent(os.environ.get("TRUSO_WAIT_TYPE", "clerk"), "case-1")
asked = clerk.send({"Ask": "approve?"}, wait="output")
if isinstance(asked, truso.Accepted) and asked.output is not None:
    wait_id = asked.output.payload["wait"]
    print(clerk.reply(wait_id, "yes", wait="processed"))
    try:
        clerk.reply(wait_id, "yes", wait="processed")
    except truso.WaitNotOpen as error:
        print(error.status, error.after_retry)  # 409 False
```

`reply(wait_id, body, *, wait="stored", timeout_ms=None, idempotency_key=None)`. The body is JSON;
bytes raise `TypeError`. A reply to a wait that is closed raises `WaitNotOpen` when the call waits.
With `wait="stored"` it returns `Stored`, and you do not learn whether the wait was open.

### erase

```python
try:
    client.agent(counter, "acct-to-erase").erase(wait="processed")
except truso.Rejected as error:
    print(error.reason)  # not_encrypted: the counter's data is not encrypted
```

`erase(*, wait="stored", timeout_ms=None)` orders the erase of the agent's data. It takes no key. Truso
erases by deleting an agent's encryption key, so it rejects the order for an unencrypted type like this
one (the `sealed` type of the test environment is an encrypted counter). See [Retries](#retries) for when
the order is repeated.

### regenerate

```python
try:
    agent.regenerate(wait="processed")
except truso.Rejected as error:
    print(error.reason)  # unknown_generator: the counter has no context view
```

`regenerate(*, generator=None, wait="stored", timeout_ms=None)` orders a new context view. It takes no
key. `erase` and `regenerate` put out nothing, so with `wait="output"` an `Accepted` has no output.

### outputs

```python
pager = agent.outputs(limit=50)
for output in pager:
    print(output.seq, output.payload)
saved = pager.cursor

for page in agent.outputs(cursor=saved).pages():
    print(len(page.items), page.more)
```

`outputs(*, cursor=None, limit=None)`. Iterating reads page after page until the gateway says there is
no more for now; iterating again starts over from the given cursor. `pager.cursor` is the `next` of the
last page read, so it is past every item of that page even if you stopped in the middle of it. A cursor
is opaque. `limit` is the size of one page (the gateway's default is 100, its maximum 1000).

An `Output` has `agent_id`, `seq`, `partition`, `offset`, `codec` and `payload`; bytes that are not
JSON are in `payload_base64` instead.

### journal

```python
for record in agent.journal():
    print(record.seq, record.kind)
```

`journal(*, cursor=None, limit=None)`, a pager as above.

### Dead letters and owners

```python
for letter in client.type(counter).dead():
    print(letter.partition, letter.offset, letter.reason)

owners = client.type(counter).owners()
print(owners.partitions, [owner.node_id for owner in owners.owners])
```

## Outcomes

A call that stored a command returns one of these frozen dataclasses. All have `partition`, `offset`
and `idempotency_key` (`None` for `erase` and `regenerate`). Their `repr` shows the position and `seq`.

| Outcome | Meaning | Also has |
|---|---|---|
| `Stored` | stored; nothing was waited for | |
| `Accepted` | the agent accepted it | `seq`, `output` (with `wait="output"`, else `None`) |
| `Duplicate` | the agent had already accepted a command with this key | `after_retry`: this answered a retry. It carries no output; read the agent's outputs |
| `Pending` | stored, and the wait ended without a result | `seq`, set if it was accepted and only the output is missing |

`Pending` is not an error and is not retried. The command may still be processed, or have become a dead
letter.

With `wait="output"`, the output is the agent's first one after the acceptance. If several callers talk
to one agent, it may belong to another command. An agent that puts out nothing for a command ends the
wait as `Pending`.

## Errors

Everything the client raises for a failed call derives from `TrusoError`. Misuse of the API (an empty
type or id, a payload that is not JSON, a bad `base_url` or key, an id or a cursor too long for a URL)
raises `ValueError` or `TypeError` before anything is sent.

| Class | When |
|---|---|
| `BadRequest` | 400 `bad_request` |
| `Unauthorized` | 401 `unauthorized` |
| `Forbidden` | 403 `forbidden` |
| `NotFound` | 404 `not_found` |
| `WaitNotOpen` | 409 `wait_not_open`; `after_retry` says it answered a retry, so an earlier attempt may have closed the wait |
| `PayloadTooLarge` | 413 `payload_too_large` |
| `Rejected` | 422 `rejected`: stored, and rejected. `reason`, `partition`, `offset` |
| `StorageFailed` | 500 `storage_error` |
| `Overloaded`, `NotReady` | 503; nothing was stored |
| `StorageUnavailable` | 503 `storage_unavailable` |
| `ApiError` | the base of the above; raised itself for a code this version does not know |
| `TransportError` | no answer: the connection failed or timed out. `cause_type` |
| `UnexpectedResponse` | an answer the client cannot read, from the gateway or a proxy. `status` |

`ApiError` has `status`, `code`, `message`, `retry_after`, `maybe_stored` and `idempotency_key`.
`TransportError` and `UnexpectedResponse` have the last two as well. Errors can be copied and pickled; a
pickled error holds its attributes, the key and the gateway's message among them.

**`maybe_stored` is true when the command may have been stored although the call failed.** It is true
on `send`, `reply`, `erase` and `regenerate` after a transport error, after a 5xx other than `not_ready`
and `overloaded`, and after an unreadable answer that is not a 4xx. It stays true
when a later attempt of the same call fails differently. It is always false for reads.

`False` does not mean that nothing was stored. The command of a `Rejected` was stored, and so was the reply
of a `WaitNotOpen`: the agent decided on them, and the error says so by its class. `maybe_stored` is false
on both unless an earlier attempt of the call failed without an answer.

**`idempotency_key` is the key of the `send` or `reply` that failed**, the one you gave or the one the
client made; `None` for every other call. To repeat the command, send it with that key: without it, the
repeat is a second command, and both may be applied.

```python
command = {"Add": {"amount": 1}}
try:
    agent.send(command)
except (truso.TransportError, truso.StorageUnavailable) as error:
    agent.send(command, idempotency_key=error.idempotency_key)
```

The dedupe window bounds this too (see [Limits](#limits)).

## Retries

A call is retried at most `max_retries` times (3 by default). The delay is random between zero and
100 ms, doubling up to 5 s. On the gateway's 503 answers a `Retry-After` header of seconds replaces it,
capped at 30 s.

| Failure | reads, `send`, `reply` | `erase`, `regenerate` |
|---|---|---|
| 503 `not_ready`, `overloaded` (nothing was stored) | retried | retried |
| transport error or timeout | retried | not retried |
| 503 `storage_unavailable` | retried | not retried |
| 502, 503 or 504 without the gateway's error body (a proxy's) | retried | not retried |
| any other answer, including 500 | not retried | not retried |

Every retry of one `send` or `reply` carries the same `Idempotency-Key`, so the agent applies the
command once. That protection has limits (see [Limits](#limits)); set `max_retries=0` where they matter.

`timeout` is 30 s by default. It is `httpx`'s timeout: the limit of each connect, read, write and wait for
a connection, not of the attempt as a whole. A call with `wait="processed"` or `"output"` uses 30 s +
`timeout_ms` (30 s if unset) + 5 s, or `timeout` if that is longer.

## Streams and follow

### follow

```python
agent.send({"Add": {"amount": 1}}, wait="output")
with agent.follow() as outputs:
    for count, output in enumerate(outputs, 1):
        print(output.seq, output.payload)
        if count == 2:
            break
```

`follow(*, cursor=None)` yields the outputs the gateway still holds after `cursor`, then each new one,
in the order of `seq` and each once, across pages, reconnects and gaps. It pages through what is stored,
then reads the stream, and pages again when the stream reports a gap.

It runs until you close it or it fails: the loop above would block if the agent had only one output.
A 500 for one of its pages ends it with `StorageFailed`. On Kafka the gateway answers a listing with 500
also for a passing error, so a long-running reader should expect it and start again.

### stream

```python
first = agent.send({"Add": {"amount": 1}}, wait="output")
agent.send({"Add": {"amount": 1}}, wait="output")
assert isinstance(first, truso.Accepted) and first.output is not None
with agent.stream(last_seq=first.output.seq) as stream:
    for item in stream:
        if isinstance(item, truso.Gap):
            print("outputs may have been left out")
        else:
            print(item.seq, item.payload)
            break
```

A stream too runs until you close it or it fails, and reading it blocks while nothing arrives.

`stream(*, last_seq=None)` yields the outputs as they are made. With `last_seq`, it first replays the later
ones from the gateway's window (by default 10,000 records or 60 s), but only if the window still holds an
output of this agent at or below `last_seq`. Otherwise it yields a `Gap` and replays nothing, even if the
window holds later outputs; use `follow()` to read them. It reconnects the same way, after the last output
it yielded. A `Gap` item says outputs may have been left out here (also when nothing was, for example after a gateway restart); `stream()`
does not fill it, `follow()` does.

```python
def watch(client: truso.Client, agent_type: str) -> None:
    with client.type(agent_type).stream() as stream:
        for item in stream:
            print(item)
```

The stream of a type cannot be resumed: after a reconnect it yields a `Gap`, and what was made in
between is not delivered. It is best effort.

A stream connects when it is first read, so outputs made before that are not in it (except those that
`last_seq` replays, as above). After 45 s without a byte it reconnects. Reconnects back off from 100 ms to 5 s and are
unlimited unless `max_reconnects` sets a limit on attempts without an event in between. An answer that
a retry cannot help, such as 401, 403 or 404, raises at once.

## asyncio

```python
import asyncio


async def main() -> None:
    async with truso.AsyncClient(url, os.environ["TRUSO_TOKEN"]) as client:
        agent = client.agent(counter, "acct-2")
        print(await agent.send({"Add": {"amount": 1}}, wait="output"))
        async for output in agent.outputs():
            print(output.seq, output.payload)
        async with agent.follow() as outputs:
            async for output in outputs:
                print(output.seq, output.payload)
                break


asyncio.run(main())
client.close()
```

The methods are those above; calls are awaited, pagers and streams are used with `async for`.
`AsyncClient.close()` is a coroutine. A stream is closed with `async with` or `aclose()`; `break` alone
does not close it.

## What the client keeps out of logs

The `str` and `repr` of the client's errors, outcomes and data objects leave out tokens, payloads, agent
ids, wait ids, keys and cursors. The attributes hold them, so do not log those.
`httpx` logs each request's URL at `INFO`; the client cuts the path and query out of it for standard
`logging` formatting. See the limits below.

## Limits

The package is not published, and its version is `0.0.0`.

Delivery and dedupe:

- A repeat of an idempotency key is recognised only within the agent's dedupe window (by default 24
  hours and 1024 ids). A type with `DEDUPE_MAX_IDS = 0` recognises none.
- A rejected command is not remembered: a repeat is decided again.
- With `wait="stored"` the answer never says `Duplicate` or `Rejected`, also on a retry.
- `wait="output"` gives the first output after the acceptance, not necessarily this command's.
- A `Duplicate` carries no output.
- A repeated reply, once the wait is closed, is answered `WaitNotOpen`, not `Duplicate`, when the call waits.
  With `wait="stored"` it returns `Stored`.
- `erase` and `regenerate` are not repeated after a failure that may have stored the order.

Streams:

- With the default `max_reconnects=None`, a wrong host or a gateway that never returns makes `stream()`
  and `follow()` block without an error. A sync stream that is blocked cannot be closed from another
  thread. To stop an async reader, cancel its task.
- With `max_reconnects=N`, `follow()` applies the limit to its page reads too (not `max_retries`).
- The stream of a type is best effort: it cannot be resumed, and what is made while it reconnects is not
  delivered.
- `follow()` holds the stream while it reads pages: an `http=` client needs two connections for each.
- `follow()` ends when one of its pages is answered with 500 (see [follow](#follow)).
- `follow()` cannot be resumed by another process, as it does not expose its cursor. To keep your place, read
  `outputs(cursor=saved).pages()`, save `pager.cursor` after you have handled a page, and drop outputs whose
  `seq` is not above the last one you handled: after a crash the last page is read again.
- `follow(cursor=...)` may repeat an output from before the cursor, if nothing is stored after the cursor
  yet and the gateway's stream lags behind storage. This was found by reading the code and has not been
  reproduced.
- On Kafka the outputs topic follows the broker's retention. Outputs that expired before they were read
  are missing and are not reported.

Transport and errors:

- `timeout` is not a total limit on an attempt.
- With the async client, a body far over the gateway's limit can end as `TransportError` with
  `maybe_stored=True` instead of `PayloadTooLarge`, after it was sent again on every retry.
- `maybe_stored` is true after every transport error of a mutating call, also when the connection was never
  made (`ConnectError`, `ConnectTimeout`, `PoolTimeout`) and nothing can have been sent. `erase` and
  `regenerate` are not repeated then either.
- The gateway speaks plain HTTP; TLS is a proxy's job.
- On Kafka the gateway answers a listing with 500 also for a passing error, which is not retried.

Logs. Ids and cursors can still reach a log through:

- a handler or formatter that does its own `%` formatting of `record.msg` and `record.args`;
- your own code or hook calling `str(request.url)`;
- an `http=` client whose authentication or event hook replaces the URL with a new one, made from text or
  with `join` (a copy made with `copy_with` or `copy_merge_params` is cut as well);
- the logs of proxies, and response headers that a proxy adds (`httpcore` logs them at `DEBUG`).

Numbers. An `int` in a JSON payload is encoded by Python's `json` module, which by default refuses more
than 4300 digits (CPython 3.10.0 to 3.10.6 has no such limit): `send` and `reply` then raise `TypeError`,
and a listing that holds such a number raises `UnexpectedResponse`. Whether an agent can read a large number is up to its types.

## What was verified

Local runs on 2026-12-29 on one macOS machine, at commit `66dd65f` plus this file. No CI run exists.
The throwaway scripts were run at `836afff` and not again.

| Claim | How | Where |
|---|---|---|
| The whole test suite passes: 985 tests | on PostgreSQL and on Kafka, each with Python 3.13.5 and 3.10.18 | `tests/` |
| `uv pip install ./sdks/python` installs it | run into a fresh virtual environment (Python 3.13.5) | this checkout |
| The quickstart's output | run on PostgreSQL and on Kafka; the output above is the Kafka run; no token in it | `examples/quickstart.py` |
| The code examples of this README run | the Python blocks, in order, on PostgreSQL and on Kafka (Python 3.13.5); `watch` in a thread with one send | this file |
| Every operation of the gateway's document has a method | test | `tests/test_contract.py`, `test_every_operation_is_covered` |
| Generated models match the committed document | test | `test_generated_models_are_current` |
| Send with each wait mode, reply, pagers, owners, dead letters | tests against a real gateway and node, both backends | `tests/integration/test_calls.py` |
| Sends with retries through gateway and node restarts are applied once | 8 agents, each with its own client, 50 increments each (400 per run), with the sync and with the async client; answers cut in the transport (not on the socket) | `test_sends_with_retries_through_restarts_are_applied_once` |
| `erase` and `regenerate` are not repeated after a cut answer | test | `test_erase_is_not_repeated_after_a_cut_connection` |
| A repeated reply after success raises `WaitNotOpen(after_retry=True)` | test | `test_reply_repeated_after_success_raises_wait_not_open_after_retry` |
| What is retried, backoff, `Retry-After`, proxy 502/503/504 | unit tests | `tests/unit/test_retry.py`, `test_client.py` |
| `follow()` yields each output once, in order, over two gateway restarts with a window of 5 records; it reconnected after each | test against a real gateway | `test_follow_is_complete_under_restart_and_gap` |
| `stream()` resumes or reports a gap | tests against a real gateway | `tests/integration/test_streams.py` |
| Idle and reconnect behaviour of streams | unit tests with a scripted transport and a silent server | `tests/unit/test_stream_client.py` |
| No token in errors, `repr` or captured logs, over the cases the test provokes | test | `test_token_never_appears` |
| Paths and queries are cut from `httpx`'s log line; a forward proxy still receives the whole URL | tests | `tests/unit/test_log_redaction.py` |
| The async client can lose a 413 | Kafka, 20 sends each with `max_retries=0`: 1 MiB, 20 `PayloadTooLarge`; 4 MiB, 19 `TransportError` | a throwaway script, not in the suite |
| An `int` of 2**70 comes back from the journal unchanged | a throwaway script, both backends, in a field the counter skips | not in the test suite |
| 4300 digits are encoded, 4301 raise `TypeError`; a listing body with 4301 digits raises `UnexpectedResponse` | a throwaway script on Python 3.13.5 and 3.10.18 calling the request builder and the page parser, no gateway | not in the test suite |
| An error holds the key of its `send` or `reply`, shows it in no `repr`, `str`, `args` or traceback, and a second call with it sends the same key | unit tests | `test_an_error_holds_the_key_of_its_command_and_does_not_show_it` |
| Errors can be copied and pickled with their attributes, and the copies show nothing either | unit test, every class and pickle protocol | `tests/test_redaction.py`, `test_an_error_and_its_copies_hold_the_key_and_do_not_show_it` |
| 110 open streams do not block a `send` on the same client | unit test over sockets, both clients | `test_open_streams_do_not_block_a_send` |
| An id or a cursor of 70 000 characters raises `ValueError` and nothing is sent | unit test | `test_an_id_or_a_cursor_too_long_for_a_url_is_a_value_error` |
| The log line stays cut when an authentication or a hook changes a copy of the URL | unit test | `test_a_url_that_an_auth_or_a_hook_rewrites_is_not_logged` |
| The timeout of a waiting call; `timeout_ms` that is negative or no `int` | unit tests | `tests/unit/test_core.py`, `test_a_bad_timeout_ms_is_refused` |
| `AsyncClient` has the methods and arguments of `Client` | unit test of the signatures | `tests/unit/test_twins.py` |
| It works with `httpx` 0.26.0, 0.27.2, 0.28.1 and 0.29.0 | the unit tests with each on Python 3.13.5, with 0.26.0 and 0.29.0 also on 3.10.18; the integration tests with 0.29.0 only | `tests/unit`, `tests/test_redaction.py` |
| Roles | partly tested: a token without the role, or for another type, gets `Forbidden`; the role of each route was read in the code | the `forbidden` tests in `tests/integration/test_calls.py`; `truso-gateway/src/auth.rs`, `routes/` |
| The range of `timeout_ms` | read in the code | `truso-gateway/src/routes/send.rs`, `config.rs` |
| The ways ids can still reach a log | read in the code | `truso/_wire.py` |
| Dedupe window defaults; `wait="output"` semantics; what `timeout` limits; the stream and `follow()` limits | read in the code, not tested by this package | `truso-core/src/agent.rs`, `truso-gateway/src/hub.rs`, `truso/_core.py`, `httpx` |
| Kafka retention of outputs; 500 on Kafka listings; repeat in `follow(cursor=...)` | read in the code, not observed | `truso-kafka/src/topics.rs`, the gateway |

Not run: Python 3.14 or PyPy; Windows or Linux; HTTPS, an HTTPS proxy, HTTP/2 or SOCKS; Redpanda; the
quickstart against a `truso gateway` started by hand instead of `truso-sdk-env`; more than one gateway.
