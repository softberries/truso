# Truso

**A runtime for durable, stateful AI agents, on Kafka or PostgreSQL. Written in Rust.**

A Truso agent belongs to one business entity: a customer, an account, a chargeback, a device. It keeps its own
state, writes every step it takes to a journal, and goes on after a crash, a deploy or the loss of its machine
from where the journal ends.

Website, with the docs, examples and benchmarks: <https://softberries.github.io/truso/>

> **Status: pre-release.** Nothing is published to crates.io, PyPI or npm, there is no container image, and APIs
> may change. Everything below was run on one machine (macOS, arm64); see [Limits today](#limits-today).

## What it does

- **The journal is the source of truth.** Every command, event, call and output of an agent is a record in
  Kafka or PostgreSQL. A node rebuilds an agent from a snapshot and the journal; its local state is only a copy.
- **A command is applied once.** The journal record, the outputs and the progress of the reader are written in
  one transaction.
- **Side effects are recorded before they happen.** An LLM call or a tool call is first journaled as an intent,
  then executed, then its result is journaled. Replay reads results; it does not make the calls again.
- **One owner per partition.** A node that was paused or cut off and comes back is fenced: its writes are
  refused.
- **Failover is automatic.** When a node dies, another takes over its partitions after a liveness timeout.

What a crash can repeat, stated exactly:

- An **LLM call** that was pending at the crash may be made again (more than once after several crashes or
  takeovers). Its answer is journaled and delivered once.
- A **tool call** follows the semantics its tool declares: `Idempotent` (retried with the same idempotency key),
  `AtMostOnce` (never run twice; a call with no recorded outcome is reported to the agent as unknown) or
  `Queryable` (the tool is asked whether the call took effect before it is run again).

## See it in three minutes

You need Docker and Rust. This starts one Kafka broker, runs a counter agent, kills it with `kill -9`, deletes
its local state and starts it again. The full walkthrough, also for PostgreSQL, is the
[quickstart](site/content/quickstart.md); a script runs every command on that page against both backends.

```bash
export TRUSO_TMP="$(mktemp -d)" AGENT="demo-$(date +%s)"
export TRUSO_PARTITIONS=4 TRUSO_LIVENESS_TIMEOUT_MS=6000
export TRUSO_STORAGE=kafka TRUSO_KAFKA_BOOTSTRAP=127.0.0.1:9092

docker compose -p truso-dev -f deploy/docker-compose.yml up -d
until docker exec truso-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:9092 > /dev/null 2>&1; do sleep 1; done
cargo build --release -p counter -p truso-cli

# Run the agent and send it three commands.
TRUSO_STATE_DIR="$TRUSO_TMP/counter" ./target/release/counter > "$TRUSO_TMP/counter.log" 2>&1 &
COUNTER_PID=$!
until ./target/release/truso owners counter > /dev/null 2>&1; do sleep 1; done
for n in 1 2 3; do ./target/release/truso send counter "$AGENT" "{\"Add\":{\"amount\":$n}}"; done
./target/release/truso outputs counter --agent "$AGENT" --max 3 --timeout 60

# Kill it, send three more while nothing runs, and delete its local state.
kill -9 "$COUNTER_PID"
for n in 4 5 6; do ./target/release/truso send counter "$AGENT" "{\"Add\":{\"amount\":$n}}"; done
rm -r "$TRUSO_TMP/counter"

# Start it again: it rebuilds from the journal and goes on.
TRUSO_STATE_DIR="$TRUSO_TMP/counter" ./target/release/counter > "$TRUSO_TMP/counter.log" 2>&1 &
./target/release/truso outputs counter --agent "$AGENT" --max 6 --timeout 60
```

The first `outputs` prints the totals 1, 3, 6. The last one prints 1, 3, 6, 10, 15, 21, the second half after a
few seconds: nothing lost, nothing counted twice. When you are done,
stop the node with `kill $!`.

## An agent

An agent is a state and two functions. `handle` decides what an input means and asks for side effects; `apply`
changes the state and must be deterministic. This is the agent of [`examples/starter`](examples/starter), which
asks an LLM for a greeting and counts greetings per name:

```rust
impl Agent for Greeter {
    const TYPE: &'static str = "greeter";
    type State = State;
    type Command = Command;
    type Event = Event;

    fn handle(state: &State, input: Input<Command>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Command::Greet(name)) => {
                let prompt = format!("Write a one-line greeting for {name}.");
                // Journaled as an intent first; the node makes the call after the commit.
                let call = ctx.call_llm(LlmRequest::prompt("fake", prompt, 256));
                Decision::Accept(vec![Event::Asked { call, name }])
            }
            Input::LlmResult(result) => {
                let Some(name) = state.pending.get(&result.call_id) else {
                    return Decision::Reject("unknown call".to_owned());
                };
                ctx.emit(&Greeting {
                    name: name.clone(),
                    count: state.greetings.get(name).copied().unwrap_or(0) + 1,
                    greeting: result.text(),
                });
                Decision::Accept(vec![Event::Greeted(result.call_id)])
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Asked { call, name } => {
                state.pending.insert(call.clone(), name.clone());
            }
            Event::Greeted(call) => {
                if let Some(name) = state.pending.remove(call) {
                    *state.greetings.entry(name).or_default() += 1;
                }
            }
            Event::Failed(call) => drop(state.pending.remove(call)),
        }
    }
}
```

(Shortened: the example also validates the name, takes the model from a setting and handles a failed call.)
A node is your own binary that registers your agents:

```rust
Node::builder()
    .storage(truso_backends::from_env().await?)
    .llm(llm)
    .register::<Greeter>(opts)
    .build()?
    .run(truso_runtime::stop_signal())
    .await?;
```

[Your first agent](site/content/first-agent.md) goes through this code, its tests and a run.

## Features

All of these are built and tested on both backends unless the row says otherwise.

| Feature | What it is | Where to look |
|---|---|---|
| Two storage backends | Kafka (transactions, consumer groups) or PostgreSQL, behind one trait | `crates/truso-kafka`, `crates/truso-postgres` |
| LLM calls | Anthropic and OpenAI providers, and a fake for tests; retries with a limit per node on concurrent calls | `crates/truso-effects`, `examples/echo-llm`, `examples/chat-agent` |
| Tool calls | HTTP tools and MCP tools, with three declared semantics | `examples/tool-agent`, `crates/truso-effects/src/tool.rs` |
| Snapshots | Lossless, every 100 records of an agent by default, so recovery does not read the whole journal | `crates/truso-runtime/tests/snapshots.rs` |
| Schema evolution | A new version of an agent reads the events and snapshots of the old one | `crates/truso-runtime/tests/schema.rs` |
| Conversations | The runtime keeps the conversation; long ones are sent to the model as a summary plus recent turns, and a summary can be regenerated from the original turns | `crates/truso-runtime/tests/conversation.rs`, `regeneration.rs` |
| Timers and human waits | `ctx.schedule`, `ctx.await_human` with a timeout; answered with `truso reply` or over HTTP | `crates/truso-runtime/tests/waits.rs` |
| Messages between agents | `ctx.send` and `ctx.ask`, delivered once | `crates/truso-runtime/tests/messages.rs` |
| Command dedupe | A command sent twice with the same id is refused as a duplicate | `crates/truso-runtime/tests/messages.rs`, `tests/chaos/tests/messages.rs` |
| Passivation | Idle agents leave memory (after 5 minutes by default) and come back unchanged | `crates/truso-runtime/src/resident.rs`, `crates/truso-runtime/tests/messages.rs` |
| Encryption and erasure | A key per agent; erasing an agent makes its journal unreadable | `crates/truso-crypt`, `crates/truso-runtime/tests/encryption.rs` |
| Large payloads | Kept in a blob store, referenced from the journal | `crates/truso-blob`, `crates/truso-runtime/tests/blobs.rs` |
| HTTP gateway | Send commands, read outputs, reply to waits; tokens with roles, scoped per agent type; OpenAPI document | `crates/truso-gateway`, `sdks/openapi.json` |
| Clients | Python (sync and asyncio), TypeScript and Rust clients for the gateway | `sdks/python`, `sdks/typescript`, `crates/truso-client` |
| CLI | `truso send`, `outputs`, `journal`, `dead`, `erase`, `regenerate`, `reply`, `owners`, `gateway` | `crates/truso-cli` |
| Testing without storage | A harness that runs an agent in memory | `crates/truso-testkit` |
| Reference app | Card chargebacks with two agent types, and a guided demo of 12 fault scenarios that checks itself | `examples/dispute-agent` |
| Deployment | A Dockerfile for any node, a Compose stack, a Helm chart (Kubernetes 1.34 or later) | [deploy](site/content/deploy.md) |
| gRPC API | | Not built |
| TLS and SASL to Kafka | | Not built |

## Kafka or PostgreSQL

Both run the same agents, and the test suites run against either. The differences that matter in practice:

| | Kafka | PostgreSQL |
|---|---|---|
| A killed node is noticed after | 45 s by default (the consumer group's session timeout) | 10 s by default |
| Kill to first output, measured with defaults | 45.4 s | 10.3 s |
| Peak throughput, one node, plain steps | 4209 commands/s | 1858 commands/s |
| Storage per step | 744 bytes | 1985 bytes |
| Connection security | plaintext only today | TLS supported by the driver; not run in our tests |

The timeout is a setting (`TRUSO_LIVENESS_TIMEOUT_MS`). With 6 s, in the deployment tests, the last of 40
outputs was there 7 to 14 s after a node was killed, on either backend.

## Benchmarks

One run on one machine (Apple M3 Max, 14 cores, everything on the same host, no real LLM), against a naive
service (one PostgreSQL row per agent) and an in-memory floor. **Both baselines do less than Truso**: they have
no journal, no command log and no deduplication, and they answer in one HTTP request, while a Truso latency
runs through storage, the node, storage and a reader. Figures are medians; ranges, the method and every caveat
are in [`benches/results/2026-12-31-m3max.md`](benches/results/2026-12-31-m3max.md).

| | Truso on Kafka | Truso on PostgreSQL | Naive service | In-memory floor |
|---|---|---|---|---|
| Peak throughput (commands/s) | 4209 | 1858 | 9034 | 73 642 |
| p50 latency at 200 commands/s (ms) | 58.5 | 27.9 | 0.79 | 0.28 |
| p99 latency at 200 commands/s (ms) | 105.3 | 61.2 | 1.77 | 1.68 |
| Peak memory with 100 000 agents (MiB) | 363 | 309 | 70 | 114 |
| Peak memory with 1 000 000 agents (MiB) | 3295 | 2220 | 71 | 248 |
| Kill to first output, 100 000 records (ms) | 45 373 | 10 342 | 21 | 29 |

Truso is slower and larger than a service that keeps one row per agent; that is the price of the journal. The
recovery row is almost all liveness timeout: the recovery itself took 0.8 s on Kafka and 0.09 s on PostgreSQL
with the state directory kept, and 1.1 s and 0.3 s without it. The result file is marked incomplete: one cell
(recovery of 1 000 000 records from an empty directory on PostgreSQL) has 1 of 3 runs.

## Deploy

A node is your binary, so there is no image to pull. [`deploy/Dockerfile`](deploy/Dockerfile) builds any node
of the workspace together with the `truso` CLI. [`deploy/compose/`](deploy/compose) runs storage, two nodes and
the gateway; [`deploy/helm/truso/`](deploy/helm/truso) runs nodes and the gateway on Kubernetes with storage of
your own. Each has a test that kills a node and checks that every command still has exactly one output. Start
with the [deploy page](site/content/deploy.md).

## Limits today

- **Run on one machine only**: macOS on arm64 with Docker Desktop. No Linux host, no amd64 image, no cluster of
  several machines.
- **Kafka is plaintext only.** There are no TLS or SASL settings, so Truso cannot connect to Confluent Cloud or
  to Amazon MSK with TLS or IAM.
- **Kafka 4.4.0 only** was tested. On Redpanda five journal tests fail.
- **No gRPC API.** The gateway is HTTP.
- **Nodes have no health endpoint.** Kubernetes restarts a node that exits and does not notice one that hangs;
  the storage does, and gives its partitions to another node.
- **Calls stuck on a provider** can hold every place of a node's effect limit for about 54 minutes at the
  default timeouts.
- **No test has called a real LLM provider.** The Anthropic and OpenAI wire formats were checked against the
  providers' documentation and exercised against a scripted local server.
- **CI runs are skipped** for now; the tests are run locally.

## Related projects

Durable execution and agent runtimes with other designs: [Temporal](https://temporal.io),
[Restate](https://restate.dev), [Akka](https://akka.io), [Dapr](https://dapr.io),
[Golem](https://www.golem.cloud). Truso's own choices are: the agent is the unit of state and of ordering; the
journal lives in a system you already run (Kafka or PostgreSQL), not in a server of its own; and a node is a
Rust library in your binary.

## Repository

```
crates/      the runtime, the storage backends, effects, the gateway, the CLI, the Rust client
examples/    counter, echo-llm, starter, tool-agent, chat-agent, dispute-agent
sdks/        Python and TypeScript clients, the OpenAPI document
deploy/      Dockerfile, Compose stack, Helm chart, the development compose file
benches/     the benchmark harness and its published result
site/        the quickstart, first-agent and deploy pages, and the script that runs them
tests/chaos/ tests that kill and pause nodes
```

## Licence

Apache-2.0. See [LICENSE](LICENSE).

## The name

Truso was a Viking-age trading post near today's Elbląg in northern Poland. Around 890 the sailor Wulfstan
described his voyage there; the report survives in the Old English Orosius. A Softberries project.
