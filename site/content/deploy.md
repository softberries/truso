---
title: Deploy
description: Run your node and the gateway with Docker Compose or on Kubernetes, and what to know before you do.
order: 3
---

A Truso deployment has three parts:

- **Storage.** Kafka or PostgreSQL. It holds the journal, which is the source of truth, and decides which node owns
  which partition.
- **Nodes.** Your own binary: a Rust program that registers your agents and runs them, as `examples/starter` does. There
  is no generic node to download. Each node keeps a local copy of its partitions' state in a state directory.
- **The gateway.** `truso gateway`, an HTTP API for sending commands and reading outputs. It is optional: a program can
  also write to the storage directly, as `truso send` does.

The repository has files for three ways to run them. Each has a test that kills a node and checks that every command
still gets exactly one output.

| Way | Files | Tested with |
|---|---|---|
| An image of your node | `deploy/Dockerfile` | Built and run by both tests below |
| Docker Compose: storage, two nodes, the gateway | `deploy/compose/` | `deploy/compose/test.sh`, Kafka and PostgreSQL |
| Kubernetes: a Helm chart for nodes and the gateway | `deploy/helm/truso/` | `deploy/helm/test.sh` on a local kind cluster (Kubernetes 1.35, one machine), Kafka and PostgreSQL |

The README in each directory has the steps and the list of what was run, what was only read in the code, and what was
not tried. This page is the part they share.

## The image

From the root of the repository:

```bash
docker build -f deploy/Dockerfile --build-arg PACKAGE=starter --build-arg BIN=starter-node -t truso-deploy/starter:latest .
```

`PACKAGE` and `BIN` name your node's package and binary in the workspace. The image holds that binary and the `truso`
CLI, and runs as uid 10001. Nothing is published to a registry: you build the image and push it where your cluster can
pull it.

## What is safe to lose

| What | If it is lost |
|---|---|
| A node process or its machine | Another node takes over its partitions after the liveness timeout and goes on. |
| A node's state directory | Nothing but time. With the directory, a restarted node resumes from it and replays only the newer journal records. Without it, it rebuilds from the last snapshots, if there are any, and the journal. |
| The gateway | Nothing is lost; callers cannot send or read until it is back. It keeps no state. |
| The storage | Everything. Back it up and replicate it as you would any database or Kafka cluster. |

## How long a takeover takes

A node that is killed is noticed only once it has been silent for the liveness timeout: 45 s on Kafka (the consumer
group's session timeout, librdkafka's default) and 10 s on PostgreSQL by default. `TRUSO_LIVENESS_TIMEOUT_MS` sets it.
A lower value takes over sooner and also takes a slow node for a dead one sooner; Kafka brokers refuse less than 6000
unless their `group.min.session.timeout.ms` is changed.

Measured:

- With the defaults, one node killed and restarted in place, with a journal of 100 000 records and its state directory
  kept: 45.4 s on Kafka and 10.3 s on PostgreSQL from the kill to the first output (medians of 5 runs,
  [`benches/results/2026-12-31-m3max.md`](https://github.com/softberries/truso/blob/main/benches/results/2026-12-31-m3max.md)).
  Nearly all of it is the timeout.
- With 6000 ms and a second node taking over, in the tests of the Compose stack and the chart: the last of 40 outputs
  was there 7 to 11 s after the kill in the final runs of both tests; one earlier run of the Compose stack on Kafka took
  14 s. That includes a 2 s delay of the fake LLM.

A node that is stopped with SIGTERM (a rollout, a drain, `docker stop`) leaves by itself, and nothing waits for the
timeout. The chart's README says when that takes longer.

## What a crash can repeat

- **A command** is applied once. The tests check each of 40 commands for exactly one output.
- **An LLM call** that was pending at the crash may be made again (more than once after several crashes or takeovers).
  Its answer is journaled and delivered once.
- **A tool call** follows the semantics its tool declares, one of three (`Semantics` in
  `crates/truso-effects/src/tool.rs`): `Idempotent`, a failed call is retried with the same idempotency key;
  `AtMostOnce`, a call never runs twice, and one with no recorded outcome is reported to the agent as unknown;
  `Queryable`, the tool is asked whether the call took effect, and a call that did not is run again.

## Security

- **Tokens.** The gateway reads a file of token hashes; `truso gateway token` prints a token once and stores nothing.
  A token has roles and agent types it may use.
- **The PostgreSQL URL** carries a password. It is passed in a variable (`TRUSO_POSTGRES_URL`), from an env file in
  Compose and from a Secret in the chart, and never on a command line.
- **LLM keys** are read from the environment by your node. Give them to the nodes only: `node.env` in Compose, a Secret
  through `node.envFrom` in the chart. The chart refuses a plain `value` for a variable whose name ends in `_KEY`,
  `_TOKEN` or `_PASSWORD`; it cannot know a secret by any other name.
- **The gateway** is published on 127.0.0.1 in the Compose stack and as a ClusterIP Service in the chart. Put TLS and
  your own ingress in front of it; neither is included.

## Limits today

- **Kafka is plaintext only.** The settings Truso reads from the environment have no TLS and no SASL. It cannot connect
  to a cluster that requires either, which includes Amazon MSK with TLS or IAM and Confluent Cloud.
- **PostgreSQL 17 or later**, and TLS to it is supported by the driver but was not run in these tests. A server whose
  certificate comes from a private authority needs that authority's certificate mounted and named in the URL; the
  chart's README says how, and that this was rendered, not run.
- **A Kafka cluster with exactly two brokers** cannot work, by the code; this was not run. Topics are created with one
  replica when there is one broker and three otherwise.
- **The chart needs Kubernetes 1.34 or later.** Its rollout guard, which stops an upgrade at the first node that cannot
  start, does nothing on older versions: on 1.33 an upgrade to an unreachable storage replaced both nodes within 2 s.
  It holds on 1.34 and 1.35.
- **Nodes have no health endpoint**, and the node of `examples/starter` serves no metrics; the node of
  `examples/dispute-agent` shows how to serve them. Kubernetes restarts a node that exits but
  does not notice one that hangs; the storage does, and gives its partitions to another node.
- **Not tried:** a Linux host or an amd64 image (every run was on macOS arm64 with Docker Desktop), an image pulled
  from a registry, several machines, a real storage class, several gateways, autoscaling, a reboot of the Compose host.
- **Port 8080** is the default of the Compose stack's gateway and also the port of the quickstart's step 7. Stop the
  quickstart's processes first, or set `TRUSO_GATEWAY_PORT` in `.env`.
