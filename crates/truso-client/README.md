# truso-client: Rust client for the Truso gateway

Sends commands to Truso agents over the gateway's HTTP `/v1` API and reads what they put out. The client is
asynchronous only and runs on `tokio`. It has no blocking interface. A caller cancels a call by dropping its
future, and ends a stream by dropping the stream.

The version is `0.0.0` and the crate is not published to crates.io. Depend on a checkout of the repository:

```toml
[dependencies]
truso-client = { path = "../truso/crates/truso-client" }
futures-util = "0.3"  # `.next()` on a stream
serde_json = "1"      # payloads you send are `serde_json::Value`; received ones are `Json`
serde = { version = "1", features = ["derive"] }  # to parse payloads into your types
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

The crate is in edition 2024. It was built with Rust 1.99.1 only. Its one feature, `rustls`, is on by default
and is what `https://` needs: without it, making a client of an `https://` URL fails with `Error::Invalid`,
unless you pass your own `reqwest::Client` with `http`.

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
cargo run -p truso-client --example quickstart
```

[`examples/quickstart.rs`](examples/quickstart.rs) sends three `Add` commands to one counter and
follows three outputs. It printed this:

```text
Accepted(AcceptedOutcome { partition: 0, offset: 0, seq: 1, .. })
{"value":1}
Stored(StoredOutcome { partition: 0, offset: 1, .. })
Stored(StoredOutcome { partition: 0, offset: 2, .. })
3 {"value":1}
6 {"value":2}
9 {"value":3}
```

The partition differs from run to run. The first line is an outcome: where the command is stored, and
the `seq` of its first journal record. The last three lines are each output's `seq` and payload; an
agent's outputs have increasing but not consecutive numbers.

## The client

```rust
use std::time::Duration;
use truso_client::{Client, Error};

fn main() -> Result<(), Error> {
    // Nothing is sent by making a client.
    let _plain = Client::new("http://127.0.0.1:18080", Some("token"))?;
    let _tuned = Client::builder("http://127.0.0.1:18080")
        .token("token")
        .timeout(Duration::from_secs(10))
        .max_retries(5)
        .max_reconnects(20)
        .idle_timeout(Duration::from_secs(60))
        .build()?;
    // A user or a password in the URL is refused.
    let refused = Client::new("http://user:secret@gateway", None);
    assert!(matches!(refused, Err(Error::Invalid(_))));
    Ok(())
}
```

`Client::new(base_url, token)` takes `None` for a gateway without authentication. `base_url` is `http://` or
`https://`, a host and at most a path. A `Client` is cheap to clone, and clones share their connections.

| Builder method | Default | What it sets |
|---|---|---|
| `token` | none | the bearer token |
| `timeout` | 30 s | the longest one attempt of a call takes, the answer's body included; a waited call may get more, see [Retries](#retries) |
| `max_retries` | 3 | attempts after the first one |
| `max_reconnects` | unlimited | reconnects in a row of a stream without an event |
| `idle_timeout` | 45 s | the longest silence of a stream before it reconnects |
| `http` | made by the client | your own `reqwest::Client` |

A `reqwest::Client` that you pass with `http` must not follow redirects
(`redirect(reqwest::redirect::Policy::none())`): `reqwest` follows them by default. It must have no retry
policy beyond `reqwest`'s default, because `erase` and `regenerate` are not safe to repeat. Each open stream
holds a connection, and a `follow` can use a second one while it reads pages after a gap, so nothing around
it may cap connections below that.

The client the crate makes follows no redirect and uses the proxy named by `HTTP_PROXY`, `HTTPS_PROXY` or
`ALL_PROXY`, minus `NO_PROXY`. A proxy receives the whole of an `http://` request: the URL with its ids,
the token and the payload.

`client.agent(type, id)` and `client.agent_type(type)` send nothing. An empty type or id, `.` and `..` are
refused by the call that would send them. A token needs the role of the call: `send`, `reply`, `erase`,
`read` (outputs, journal, streams) or `admin` (regenerate, dead letters, owners).

### ready

```rust,no_run
use truso_client::Client;

async fn ready(client: &Client) {
    println!("{}", client.ready().await);
}
```

One `GET /readyz`, without the token and without retries. `false` if the gateway does not answer 200, also
if there is no answer at all, so it does not tell "not ready" from "unreachable".

### send

```rust,no_run
use std::time::Duration;
use serde_json::json;
use truso_client::{Agent, Error, SendOptions, SendOutcome, Wait};

async fn send(agent: &Agent) -> Result<(), Error> {
    let options = SendOptions::default()
        .wait(Wait::Output)
        .wait_timeout(Duration::from_secs(10));
    let outcome = agent.send(json!({"Add": {"amount": 2}}), options).await?;
    if let SendOutcome::Accepted(accepted) = outcome {
        if let Some(output) = accepted.output {
            println!("{} {:?}", accepted.seq, output.payload.map(|p| p.as_str().to_owned()));
        }
    }
    Ok(())
}
```

A `serde_json::Value` is sent as JSON, a `Vec<u8>` as `application/octet-stream`. The options are `wait`
(`Stored` unless set), `wait_timeout` and `idempotency_key` (a new UUID v4 unless set).

| `wait` | The gateway answers when | Outcomes |
|---|---|---|
| `Stored` | the command is stored | `Stored` |
| `Processed` | the agent has decided | `Accepted`, `Duplicate`, `Pending`, or the error `Rejected` |
| `Output` | the agent's first output after the acceptance is stored | the same, and `Accepted`'s `output` |

`wait_timeout` is how long the gateway waits, sent in whole milliseconds: 30 s by default, and with the
gateway's default settings from 1 ms to 120 s. Zero and longer values reach the gateway, which answers
`bad_request`.

### reply

An agent that waits for a person puts out `{"wait": <id>, "request": ...}`. The `clerk` type of the
test environment does (`types.clerk`).

```rust,no_run
use serde_json::json;
use truso_client::{Agent, ReplyOptions, SendOptions, SendOutcome, Wait};

async fn ask(clerk: &Agent) -> Result<(), Box<dyn std::error::Error>> {
    let options = SendOptions::default().wait(Wait::Output);
    let SendOutcome::Accepted(asked) = clerk.send(json!({"Ask": "approve?"}), options).await? else {
        return Ok(());
    };
    let Some(payload) = asked.output.and_then(|output| output.payload) else {
        return Ok(());
    };
    let asked = payload.to_value()?;
    let wait_id = asked["wait"].as_str().ok_or("no wait in the output")?;
    let processed = ReplyOptions::default().wait(Wait::Processed);
    println!("{:?}", clerk.reply(wait_id, json!("yes"), processed.clone()).await?);
    // The wait is closed now.
    let again = clerk.reply(wait_id, json!("yes"), processed).await;
    println!("{}", again.expect_err("closed")); // status 409, code wait_not_open
    Ok(())
}
```

The body is JSON. `ReplyOptions` has the same three settings as `SendOptions`. A reply to a wait that is
closed fails with `ApiErrorKind::WaitNotOpen` when the call waits. With `Wait::Stored` it returns `Stored`,
and you do not learn whether the wait was open.

### erase and regenerate

```rust,no_run
use truso_client::{Agent, ApiErrorKind, EraseOptions, Error, RegenerateOptions, Wait};

async fn orders(agent: &Agent) -> Result<(), Error> {
    let erased = agent.erase(EraseOptions::default().wait(Wait::Processed)).await;
    let options = RegenerateOptions::default().wait(Wait::Processed);
    let regenerated = agent.regenerate(options).await;
    for result in [erased, regenerated] {
        match result {
            Err(Error::Api(error)) => match &error.kind {
                ApiErrorKind::Rejected { reason, .. } => println!("rejected: {reason}"),
                _ => return Err(error.into()),
            },
            other => println!("{:?}", other?),
        }
    }
    Ok(())
}
```

For an unencrypted `counter` this printed `rejected: not_encrypted` and `rejected: unknown_generator`:
Truso erases by deleting an agent's encryption key, and a counter has no context view to rebuild. The
`sealed` type of the test environment is an encrypted counter.

Neither call takes a key, and neither is repeated after a failure that may have stored the order (see
[Retries](#retries)). `RegenerateOptions::generator` picks a generator other than the type's own. They put out
nothing, so with `Wait::Output` an `Accepted` has no output.

### outputs, journal, dead letters, owners

```rust,no_run
use futures_util::StreamExt;
use truso_client::{Agent, AgentType, Error, PageOptions};

async fn read(agent: &Agent, kind: &AgentType) -> Result<(), Error> {
    // Page by page.
    let mut pager = agent.outputs(PageOptions::default().limit(50));
    while let Some(page) = pager.next_page().await? {
        println!("{} {}", page.items.len(), page.more);
    }
    // A later pager reads on from there.
    let saved = pager.cursor().map(str::to_owned).unwrap_or_default();
    let later = agent.outputs(PageOptions::default().cursor(saved));

    // Item by item.
    let mut outputs = later.into_stream();
    while let Some(output) = outputs.next().await {
        println!("{}", output?.seq);
    }
    let mut records = agent.journal(PageOptions::default()).into_stream();
    while let Some(record) = records.next().await {
        let record = record?;
        println!("{} {}", record.seq, record.kind);
    }
    let mut letters = kind.dead(PageOptions::default()).into_stream();
    while let Some(letter) = letters.next().await {
        let letter = letter?;
        println!("{} {} {}", letter.partition, letter.offset, letter.reason);
    }
    let owners = kind.owners().await?;
    println!("{} {}", owners.partitions, owners.owners.len());
    Ok(())
}
```

A pager reads until the gateway says there is no more for now. Nothing is asked before the first page is.
`Pager::cursor` is the `next` of the last page read, so it is past every item of that page even if you
stopped in the middle of `into_stream`. A cursor is opaque. `limit` is the size of one page (the gateway's
default is 100, its maximum 1000).

## Payloads

`Output::payload`, `Record::payload` and `DeadLetter::payload` are `Option<Json>`. `Json` is the text the
gateway sent: the digits, the key order and the depth are kept. Bytes that are not JSON are in
`payload_base64` instead.

```rust
use serde::Deserialize;
use truso_client::Json;

#[derive(Deserialize)]
struct Counted {
    value: i64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let payload: Json = serde_json::from_str(r#"{"value": 3}"#)?;
    assert_eq!(payload.as_str(), r#"{"value": 3}"#);
    assert_eq!(payload.parse::<Counted>()?.value, 3);
    assert_eq!(payload.to_value()?["value"], 3);

    // 2^64: exact as a `u128`.
    let big: Json = serde_json::from_str("18446744073709551616")?;
    assert_eq!(big.parse::<u128>()?, 1 << 64);

    // Kept as text; `serde_json` cannot hold it as a `Value`.
    let huge: Json = serde_json::from_str("1e400")?;
    assert!(huge.to_value().is_err());
    Ok(())
}
```

This differs from the Python and TypeScript clients, which hand out decoded values. `to_value` and `parse`
have `serde_json`'s limits: no more than 127 levels of nesting and no `1e400`. `to_value` reads an integer
outside 64 bits as an `f64`; `parse::<u128>` and `parse::<i128>` read one in their range exactly. An `f64` can
also come back one unit off unless `serde_json`'s `float_roundtrip` feature is on; add `serde_json = { version = "1", features = ["float_roundtrip"] }` if that matters.

## Outcomes

`send`, `reply`, `erase` and `regenerate` return a `SendOutcome`. All variants have `partition`, `offset`
and `idempotency_key()` (`None` for `erase` and `regenerate`). Their `Debug` shows the position and `seq`.

| Variant | Meaning | Also has |
|---|---|---|
| `Stored` | stored; nothing was waited for | |
| `Accepted` | the agent accepted it | `seq`, `output` (with `Wait::Output`, else `None`) |
| `Duplicate` | the agent had already accepted a command with this key | `after_retry`: this answered a retry. It carries no output |
| `Pending` | stored, and the wait ended without a result | `seq`, set if it was accepted and only the output is missing |

`Pending` is not an error and is not retried. With `Wait::Output` the output is the agent's first one after
the acceptance. If several callers talk to one agent, it may belong to another command.

## Errors

A rejected command (422) and a reply to a wait that is not open (409) are errors. Everything else that was
stored comes back as one of the four outcomes.

`Error`, `ErrorCode`, `RejectionCode`, the wire types in `models` and `Page` are `#[non_exhaustive]`: match
them with a wildcard arm, and do not build them by literal.

| `Error` | When |
|---|---|
| `Api(ApiError)` | the gateway answered with an error: `status`, `kind`, `code()`, `message()`, `retry_after` |
| `Transport(TransportError)` | no answer; `kind` is `Connect`, `Timeout`, `Body` or `Other` |
| `Unexpected(UnexpectedResponse)` | an answer the client cannot read, from the gateway or a proxy; `status` |
| `Invalid(InvalidInput)` | the client refused the call and sent nothing: a bad base URL, token, id, key, duration or a URL that is too long |

| `ApiErrorKind` | Status and code |
|---|---|
| `BadRequest` | 400 `bad_request` |
| `Unauthorized` | 401 `unauthorized` |
| `Forbidden` | 403 `forbidden` |
| `NotFound` | 404 `not_found` |
| `WaitNotOpen { after_retry }` | 409 `wait_not_open`; `after_retry` says it answered a retry, so an earlier attempt may have closed the wait |
| `PayloadTooLarge` | 413 `payload_too_large` |
| `Rejected { reason, partition, offset }` | 422 `rejected`: stored, and rejected. `reason` is a string of the runtime |
| `StorageError` | 500 `storage_error` |
| `Overloaded`, `NotReady` | 503; nothing was stored |
| `StorageUnavailable` | 503 `storage_unavailable` |
| `Other` | a code this version does not know; `code()` has it |

**`Error::maybe_stored()` is true when the command or order may have been stored although the call failed.**
It is true on `send`, `reply`, `erase` and `regenerate` after a transport error, after a 5xx of the gateway
other than a 503 `not_ready` or `overloaded`, and after an unreadable answer that is not a 4xx. It stays true
when a later attempt of the same call fails differently. It is false for every read.

`false` does not mean that nothing was stored. The command of a `Rejected` was stored, and so was the reply
of a `WaitNotOpen`. `maybe_stored()` is false on both unless an earlier attempt may have stored it.

It is also true when the failure is that no connection was made; the client does not act on that.
`Error::is_connect()` says that no attempt of the call made a connection, so nothing of it was sent. False
does not say that one was made. For `stream` and `follow` it speaks of the last attempt only.

**`Error::idempotency_key()` is the key of the `send` or `reply` that failed**, the one you gave or the one
the client made. It is `None` on every other call and on `Invalid`. To repeat the command, send it with that
key: without it, the repeat is a second command, and both may be applied. In the example below the second
`send` is a new call: its error's `maybe_stored()` does not carry the first one's.

```rust,no_run
use serde_json::json;
use truso_client::{Agent, Error, SendOptions, SendOutcome};

async fn add(agent: &Agent) -> Result<SendOutcome, Error> {
    let command = json!({"Add": {"amount": 1}});
    let failed = match agent.send(command.clone(), SendOptions::default()).await {
        Ok(outcome) => return Ok(outcome),
        Err(error) => error,
    };
    match failed.idempotency_key() {
        Some(key) if failed.maybe_stored() => {
            let same = SendOptions::default().idempotency_key(key);
            agent.send(command, same).await
        }
        _ => Err(failed),
    }
}
```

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

Every retry of one `send` or `reply` carries the same `Idempotency-Key`, so the agent applies the command
at most once, within the limits below. Set `max_retries(0)` where they matter.

`timeout` (30 s) is the limit of one attempt. A call with `Wait::Processed` or `Wait::Output` is given 30 s +
`wait_timeout` (30 s if unset) + 5 s, or `timeout` if that is longer.

## Cancelling

Dropping the future of a call ends it and its retries. The command of a dropped `send` or `reply` may
already be stored, and the key the client made for it is lost with the future. If you need to repeat it, give
the key yourself:

```rust,no_run
use std::time::Duration;
use serde_json::json;
use tokio::time::timeout;
use truso_client::{Agent, Error, SendOptions};

async fn add_order(agent: &Agent, order: &str) -> Result<(), Error> {
    let command = json!({"Add": {"amount": 1}});
    let options = SendOptions::default().idempotency_key(format!("order-{order}"));
    let sent = agent.send(command.clone(), options.clone());
    match timeout(Duration::from_secs(2), sent).await {
        Ok(result) => {
            result?;
        }
        // It may be stored. With the same key this is the same command.
        Err(_) => {
            agent.send(command, options).await?;
        }
    }
    Ok(())
}
```

A key is 1 to 256 visible ASCII characters, with spaces only inside.

## Streams and follow

Both are `futures_util::Stream`s. A stream does nothing until it is polled, ends only after an error, and
closes its connection when it is dropped. The client starts no task for it.

### follow

```rust,no_run
use futures_util::StreamExt;
use truso_client::{Agent, Error, FollowOptions};

async fn follow(agent: &Agent) -> Result<(), Error> {
    let mut outputs = agent.follow(FollowOptions::default()).take(2);
    while let Some(output) = outputs.next().await {
        println!("{}", output?.seq);
    }
    Ok(())
}
```

`follow` yields the outputs the gateway still holds after `FollowOptions::cursor` (all of them without one),
then each new one, in the order of `seq` and each once, across pages, reconnects and gaps. It pages through
what is stored, then reads the stream, and pages again when the stream reports a gap.

It waits for new outputs for as long as it is let: the loop above waits if the agent has only one output.
A 4xx or a 500 ends it.

### stream

```rust,no_run
use futures_util::StreamExt;
use truso_client::{Agent, Error, StreamItem, StreamOptions};

async fn stream(agent: &Agent, after: u64) -> Result<(), Error> {
    let mut items = agent.stream(StreamOptions::default().last_seq(after));
    while let Some(item) = items.next().await {
        match item? {
            StreamItem::Gap => println!("outputs may have been left out"),
            StreamItem::Output(output) => {
                println!("{}", output.seq);
                break;
            }
        }
    }
    Ok(())
}
```

`stream` yields the outputs as they are made. With `last_seq`, it first replays the later ones from the
gateway's window (by default 10,000 records or 60 s), but only if the window still holds an output of this
agent at or below `last_seq`. Otherwise it yields a `Gap` and replays nothing; use `follow` to read them. It
reconnects the same way, after the last output it yielded. A `Gap` can also appear when nothing was left out,
for example after a gateway restart. `stream` does not fill it, `follow` does.

Without `last_seq` it starts when its first connection is open: outputs made before that, also while it is
still trying to connect, are not reported as a gap. `follow` has them.

```rust,no_run
use futures_util::StreamExt;
use truso_client::{AgentType, Error};

async fn watch(kind: &AgentType) -> Result<(), Error> {
    let mut items = kind.stream();
    while let Some(item) = items.next().await {
        println!("{:?}", item?);
    }
    Ok(())
}
```

The stream of a type cannot be resumed: after a reconnect it yields a `Gap`, and what was made in between is
not delivered. What was made before its first connection opened is not delivered either, and no `Gap` says so.
It is best effort.

After 45 s without a byte a stream reconnects. Reconnects back off from 100 ms to 5 s (on a 503 of
the gateway its `Retry-After` replaces the delay, up to 30 s) and are unlimited
unless `max_reconnects` sets a limit on attempts without an event in between. An answer that a retry cannot
help, such as 401, 403 or 404, ends the stream at once.

## Differences from the Python client

- `timeout` limits a whole attempt, the answer's body included. Python's limits each wait for a connection or
  for data. A listing page that takes more than 30 s to arrive, without ever stalling that long, fails here
  with the default and succeeds there.
- An agent type, agent id or wait id of `.` or `..` is refused. Python sends them as `%2E` and `%2E%2E`.

## What the client keeps out of `Debug` and logs

The `Display` and `Debug` of the client's errors, outcomes, options and data types leave out tokens,
payloads, agent ids, wait ids, keys and cursors. The data types' fields hold them and `Serialize` writes them
in full, so do not log those. `ApiError::message()` is the gateway's text and is in neither.

The client logs nothing itself. `reqwest` and `hyper-util` log at `DEBUG` and `TRACE`. In a run with a
`TRACE` subscriber, this crate's default dependencies printed the gateway's host and port and the state of
connections; no path, query, header or body. A build in which another crate turns on more features of
`reqwest` or `hyper` (HTTP/2, for example) was not looked at.

## Limits

The crate is not published, and its version is `0.0.0`.

Runtime:

- `tokio` only, with time and I/O enabled. There is no blocking client.

Delivery and dedupe:

- A repeat of an idempotency key is recognised only within the agent's dedupe window (by default 24 hours and
  1024 ids). A type with `DEDUPE_MAX_IDS = 0` recognises none. Outside the window, or on such a type, the
  key protects nothing and a retry can apply a command twice.
- A rejected command is not remembered: a repeat is decided again.
- With `Wait::Stored` the answer never says `Duplicate` or `Rejected`, also on a retry.
- `Wait::Output` gives the first output after the acceptance, not necessarily this command's.
- A `Duplicate` carries no output.
- A repeated reply, once the wait is closed, is answered `WaitNotOpen`, not `Duplicate`, when the call waits.
  With `Wait::Stored` it returns `Stored`.
- A dropped `send` or `reply` may have stored the command (see [Cancelling](#cancelling)).
- `erase` and `regenerate` are not repeated after a failure that may have stored the order.

Streams:

- With no `max_reconnects`, a wrong host or a gateway that never returns makes a stream retry silently for
  ever. Put a `tokio::time::timeout` around `next()` if that is not wanted.
- With `max_reconnects(N)`, `follow` applies that limit to its page reads too (not `max_retries`).
- The stream of a type is best effort.
- `follow` keeps its stream open while it reads pages after a gap, so one `follow` can use two connections.
- `follow` does not expose its cursor, so another process cannot resume it. To keep your place, read
  `outputs` page by page, save `Pager::cursor` after you have handled a page, and drop outputs whose `seq` is
  not above the last one you handled.
- `follow` from a cursor may yield outputs from just before the cursor once more, if nothing is stored after
  it yet and the gateway's stream lags behind storage. This was found by reading the code and has not been
  reproduced.
- A line of the event stream that never ends grows the client's buffer without limit.
- `follow` ends when one of its pages is answered with 500. On Kafka the gateway answers a listing with 500
  also for a passing error, so a long-running reader should expect it and start again.
- On Kafka the outputs topic follows the broker's retention. Outputs that expired before they were read are
  missing and are not reported.

Transport and errors:

- A body far over the gateway's limit can end as `Error::Transport` with `maybe_stored()` true instead of
  `PayloadTooLarge`. With `max_retries(0)` this happened in 4 to 9 of 20 sends of 2 to 16 MiB on Kafka, and in
  3 and 5 of 20 sends of 24 and 64 MiB on PostgreSQL, whose limit is higher. With retries the body is sent
  again each time.
- `maybe_stored()` is true after every transport error of a mutating call, also when no connection was made.
  `erase` and `regenerate` are not repeated then either. `is_connect()` tells that case apart (see
  [Errors](#errors)).
- The response body is read whole, with no size limit in the client.
- The gateway speaks plain HTTP; TLS is a proxy's job.

## What was verified

Local runs on 2026-12-29 on one macOS machine, Rust 1.99.1. No CI run exists. The tests were run on the code
this file is committed with. The throwaway runs, "not in the suite", were made at commit `72a4e4b` plus this
file, the example, its dev-dependency and the doc-test item in `src/lib.rs`, before the fixes of the final
review, except where a row says otherwise.

| Claim | How | Where |
|---|---|---|
| The crate's tests pass: 119 unit, 10 contract, 48 integration, 14 doc | `cargo test -p truso-client` with `TRUSO_TEST_STORAGE` `postgres` and `kafka` | `src/`, `tests/` |
| The README's Rust blocks compile; those not marked `no_run` run | `cargo test -p truso-client --doc` | this file |
| The blocks that need a gateway work, and print what is said of them | each block's function called from a throwaway crate, on PostgreSQL and Kafka; `ready` and the Cancelling block again after their last change | not in the suite |
| The quickstart's output | run on PostgreSQL and on Kafka; the output above is the Kafka run; no token in it | `examples/quickstart.rs` |
| A path dependency and a git dependency (on the local repository, at `72a4e4b`) build | two throwaway crates outside the repository | not in the suite |
| Every operation of the gateway's document has a request builder | test | `tests/contract.rs`, `every_operation_is_covered` |
| Wire types match the committed OpenAPI document | test | `tests/contract.rs`, `types_match_the_document` |
| Each wait mode, reply, pagers, owners, dead letters, roles (partly) | tests against a real gateway and node, both backends | `tests/calls.rs` |
| Sends with retries through gateway and node restarts are applied once | 8 senders, 50 increments each (400), answers lost on the way | `tests/promises.rs`, `sends_with_retries_through_restarts_are_applied_once` |
| A dropped `send` repeated with the same key is applied once | test | `dropped_send_repeated_with_the_same_key_is_applied_once` |
| `erase` and `regenerate` are not repeated after a cut answer | tests | `erase_is_not_repeated_after_a_cut_connection` and its twin |
| A repeated reply after success is `WaitNotOpen { after_retry: true }` | test | `reply_repeated_after_success_is_wait_not_open_after_retry` |
| What is retried, backoff, `Retry-After`, proxy 502/503/504, `maybe_stored`, the key on errors | unit tests | `src/retry.rs`, `src/transport.rs`, `src/error.rs` |
| `is_connect()` is true only if no attempt of the call made a connection | unit test with scripted answers | `src/transport.rs`, `is_connect_says_that_no_attempt_made_a_connection` |
| Without `rustls` an `https://` URL is refused, unless a client is given | `cargo test -p truso-client --no-default-features --lib`, 120 passed | `src/transport.rs`, `without_rustls_an_https_url_is_refused_unless_a_client_is_given` |
| Without `last_seq`, or on a type, nothing reports what was made before the first connection | read in the code | `src/stream.rs`, `Live::next` |
| Python's `timeout` is per wait, not per attempt | read in the code, not run | `sdks/python/src/truso/client.py`, `_core.py` |
| Python sends `.` and `..` as `%2E` and `%2E%2E` | read in the code; the request `httpx` 0.29.0 builds has that path | `sdks/python/src/truso/_core.py`, `path` |
| No redirect is followed | test | `a_redirect_is_not_followed_and_its_location_is_not_kept` |
| `follow` yields each output once and in order over gateway restarts and gaps | test against a real gateway | `tests/streams.rs`, `follow_is_complete_under_restart_and_gap` |
| A dropped stream or `follow` closes its connection | tests | `tests/streams.rs`, `a_dropped_..._closes_its_connection_and_asks_nothing` |
| 110 open streams do not block a `send` | test | `open_streams_do_not_block_a_send` |
| No token, key, id, cursor or payload marker in errors and `Debug`, over the cases the test provokes | test | `token_never_appears` |
| What `TRACE` logging prints | a throwaway crate with `tracing-subscriber` against the PostgreSQL environment: send, listings, follow, stream, a refused connection | not in the suite |
| The proxy is taken from `HTTP_PROXY` and receives URL, token and payload | a throwaway listener as the proxy; `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` were not tried | not in the suite |
| `f64` read one unit off without `float_roundtrip` | a throwaway crate: 29,599 of 100,000 random bit patterns differed, 0 with the feature | not in the suite |
| The lost 413 | a throwaway crate, 20 sends per size with `max_retries(0)`, both backends | not in the suite |
| `reqwest` has no limit on open connections | read in the `reqwest` 0.13.5 source | `ClientBuilder` |
| Dedupe defaults, `DEDUPE_MAX_IDS = 0`, rejected commands not remembered | read in the code, not tested by this crate | `truso-core/src/agent.rs`, `step.rs` |
| `wait_timeout` range, page limits, stream window, roles of the routes | read in the code | `truso-gateway/src/config.rs`, `routes/`, `hub.rs` |
| 500 on Kafka listings; Kafka retention of outputs; the repeat in `follow` from a cursor | read in the code or recorded earlier, not observed | the gateway, `truso-kafka/src/topics.rs` |
| The endless line | read in the code | `src/sse.rs` |

Not run: TLS, an HTTPS proxy, HTTP/2; Linux or Windows; Redpanda; a Rust older than 1.99.1; the quickstart
against a `truso gateway` started by hand instead of `truso-sdk-env`; more than one gateway.
