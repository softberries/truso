---
title: Kill -9 an AI agent and see what is left
description: Truso journals every step of an agent in Kafka or PostgreSQL. What that buys after a crash, what it costs, and what does not work yet.
date: 2026-12-31
---

An AI agent that does real work is a long-running process with state: a conversation, a half-finished plan, a tool
call that went out and has not come back. Processes die. The interesting question is what is left afterwards, and
whether the agent can go on without doing something twice.

Truso is our answer to that question. It is a runtime for stateful agents, written in Rust, that writes every step an
agent takes to a journal in Kafka or PostgreSQL. This post shows what that gives you, measured, and where it stops.
It is a pre-release: nothing is published to a package registry yet, and everything below was run on one machine.

## The demonstration

The quickstart runs a counter agent, sends it the amounts 1, 2 and 3, and reads the totals 1, 3, 6. Then it does
three things in a row that a demo usually avoids:

```bash
kill -9 "$COUNTER_PID"
./target/release/truso send counter "$AGENT" '{"Add":{"amount":4}}'
./target/release/truso send counter "$AGENT" '{"Add":{"amount":5}}'
./target/release/truso send counter "$AGENT" '{"Add":{"amount":6}}'
rm -r "$TRUSO_TMP/counter"
```

The node is killed without a chance to shut down, three commands arrive while nothing runs, and the node's local state
is deleted. A new process then prints:

```text
demo-1798736097 seq=3 {"value":1}
demo-1798736097 seq=6 {"value":3}
demo-1798736097 seq=9 {"value":6}
demo-1798736097 seq=12 {"value":10}
demo-1798736097 seq=15 {"value":15}
demo-1798736097 seq=18 {"value":21}
```

The total goes on from 6 to 10, 15 and 21. The new process had no copy of the 6. It read the journal and applied the
agent's events again. A lost command or one counted twice would give other numbers. A script runs every command of
that page against Kafka and against PostgreSQL, so the page cannot drift from the code.

## How it works

An agent is a state and two functions. `handle` reads an input and decides which events to record and which calls to
ask for. `apply` changes the state from an event and is deterministic. The runtime does the rest:

- The journal record, the agent's outputs and the reader's progress are written in one transaction, so a command is
  applied once.
- A side effect is journaled as an intent before it happens, and its result is journaled afterwards. Replay reads
  results. It does not make calls again.
- One node owns a partition. A node that was paused and comes back late is fenced: its writes are refused.
- Local state is a copy. With it, a restart replays only newer records; without it, the node rebuilds from snapshots
  and the journal.

## What "once" means for an LLM call

It is tempting to write "exactly-once LLM calls". That would be false, and it is worth saying why. If a node dies
after it sent a request to a provider and before it recorded the answer, nobody can know whether the provider did the
work. Truso makes the call again. So the precise statement is this: a pending LLM call may be made again, more than
once after several crashes or takeovers; its answer is journaled and delivered to the agent once.

For tools the agent's author chooses, because only they know the tool. A tool declares one of three semantics.
`Idempotent`: a failed call is retried with the same idempotency key. `AtMostOnce`: a call never runs twice, and one
with no recorded outcome is reported to the agent as unknown. `Queryable`: the tool is asked whether the call took
effect, and a call that did not is run again.

## What it costs

We measured Truso against a naive service that keeps one PostgreSQL row per agent, and against an in-memory floor.
Both baselines do less: they have no journal, no command log and no deduplication. One run, one machine (an Apple M3
Max), medians:

| | Truso on Kafka | Truso on PostgreSQL | Naive service |
|---|---|---|---|
| Peak throughput (commands/s) | 4209 | 1858 | 9034 |
| p50 latency at 200 commands/s (ms) | 58.5 | 27.9 | 0.79 |
| Peak memory with 100 000 agents (MiB) | 363 | 309 | 70 |

Truso is slower and larger. That is the price of the journal, and for an agent whose every step is an LLM call that
takes seconds, tens of milliseconds are not where the time goes. The latency figures are also not like for like: a
Truso latency ends when the output is read from the outputs stream, a baseline's at its HTTP response.

The number that matters more in practice is how long a takeover takes. A killed node is only noticed once it has been
silent for a liveness timeout: 45 s by default on Kafka and 10 s on PostgreSQL. With the defaults, the first output
after a kill came after 45.4 s and 10.3 s; the rebuilding of state itself took under a second on Kafka and under a
tenth of a second on PostgreSQL, with a journal of 100 000 records and the state directory kept. With the timeout set
to 6 s, in our deployment tests, the last of 40 outputs was there 7 to 14 s after a node was killed.

## What we found while writing the deployment files

Two findings are worth passing on, because neither is about Truso.

Our Helm chart replaces nodes one at a time and relies on `minReadySeconds` to stop a rollout whose nodes cannot start.
On Kubernetes 1.33 that did nothing for a StatefulSet with parallel pod management: after an upgrade to an unreachable
storage, the second node was replaced 2 s after the first, and none was left. On 1.34 (run with Kafka) and 1.35 the
rollout stopped at the first pod. The chart now requires 1.34.

And `kubectl delete pod --grace-period=0 --force` is not a kill. On our kind cluster the process still got SIGTERM and
stopped cleanly,
so a test built on it proved nothing about crashes. Our test now sends SIGKILL and checks for exit code 137.

## What does not work yet

- Everything was run on macOS on arm64 with Docker Desktop. No Linux host and no cluster of several machines yet.
- Kafka connections are plaintext: there is no TLS or SASL setting.
- No test has called a real LLM provider. The Anthropic and OpenAI wire formats were exercised against a scripted
  local server.
- The gateway is HTTP only, and nodes have no health endpoint.

## Try it

The [quickstart](../docs/quickstart.html) takes a few minutes: both tutorial pages ran in 2 min 49 s from a new clone
on our machine, with the downloads already cached. Then read [an agent's code](../docs/first-agent.html), or see what
[the journal costs](../benchmarks.html) in full.
