---
title: Quickstart
description: Run a durable agent on Kafka or PostgreSQL, kill it with kill -9, and see that nothing is lost or counted twice.
order: 1
---

From a new clone, this page and the next one, [Your first agent](first-agent.md), ran in 2 min 49 s on an Apple M3 Max
(14 cores), with the crates and the Kafka image already downloaded: 64 s for the build of step 3 and 65 s for the
first-agent page, most of it its test build. Your first run also downloads the crates and one image, and a slower
machine compiles longer.

You run a small agent, kill its process with `kill -9`, start it again and check what it did. Then you do the same in the
middle of an LLM call. The LLM is a fake that echoes the prompt, so you need no key and no account.

A Truso agent is a state and two functions. A process that runs agents is a *node*. A node writes every input, event,
call and output of an agent to a journal, in Kafka or in PostgreSQL. The journal is the source of truth: from it, a node
can rebuild the agent.

## 1. Prerequisites

- Docker with Compose.
- Rust, installed with `rustup`. The file `rust-toolchain.toml` selects the stable channel; this page was run with 1.99.1.
  If yours is older, run `rustup update stable`.
- A C and a C++ compiler, `make` and `bash`. The build compiles librdkafka, the Kafka client, from source.
  This was checked on macOS (arm64) only, not on Linux, where a bare system may need more packages. One crate,
  `aws-lc-sys`, also needs CMake if its normal build cannot run on your system.
- `curl`, for step 7.
- Free ports on 127.0.0.1: 9092 for Kafka or 54329 for PostgreSQL, and 8080 for step 7.
- About 4 GB of disk for the builds (1.1 GB for the release build of step 3, the rest for the test build of step 8), and
  about 0.5 GB for the image of Kafka or PostgreSQL.

Clone `https://github.com/softberries/truso` and stay in the root of the repository. Use one terminal, with `bash` or
`zsh`, for the whole page: later steps use variables set in earlier ones.

## 2. Start storage

Set a directory for temporary files, an id for your agent, the number of partitions, and how long a silent node counts
as alive (step 5 explains it). The id is new each time, so you can repeat the page on the same storage.

```bash
export TRUSO_TMP="$(mktemp -d)"
export AGENT="demo-$(date +%s)"
export TRUSO_PARTITIONS=4
export TRUSO_LIVENESS_TIMEOUT_MS=6000
```

Then choose one of the two. The rest of the page is the same for both.

**Kafka.** Start one broker, wait until it answers, and tell Truso where it is:

```bash
docker compose -p truso-dev -f deploy/docker-compose.yml up -d
until docker exec truso-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:9092 > /dev/null 2>&1; do sleep 1; done
export TRUSO_STORAGE=kafka
export TRUSO_KAFKA_BOOTSTRAP=127.0.0.1:9092
```

**PostgreSQL.** The user and password in this URL are the development-only values from `deploy/docker-compose.yml`. The
URL goes into a variable, not into an option, because other users of a machine can see the options of a process:

```bash
docker compose -p truso-dev -f deploy/docker-compose.yml up -d --wait postgres
export TRUSO_STORAGE=postgres
export TRUSO_POSTGRES_URL=postgres://truso:truso-dev@127.0.0.1:54329/truso
```

## 3. Build

Build two example nodes, the starter for the next page, and the command-line tool `truso`:

```bash
cargo build --release -p counter -p echo-llm -p starter -p truso-cli
```

The last line, here from a run with little left to build:

```text
    Finished `release` profile [optimized] target(s) in 6.48s
```

## 4. Run an agent

Start a node with the `counter` agent in the background, and wait until it has set up its storage. `TRUSO_STATE_DIR` is
where the node keeps a local copy of the state of its agents, so that it can start faster:

```bash
TRUSO_STATE_DIR="$TRUSO_TMP/counter" ./target/release/counter > "$TRUSO_TMP/counter.log" 2>&1 &
COUNTER_PID=$!
until ./target/release/truso owners counter > /dev/null 2>&1; do sleep 1; done
```

If this does not return, the node may have stopped: look at `$TRUSO_TMP/counter.log`.

Send it three commands. `truso send` writes a command to storage and prints where it is; it does not wait for the agent:

```bash
./target/release/truso send counter "$AGENT" '{"Add":{"amount":1}}'
./target/release/truso send counter "$AGENT" '{"Add":{"amount":2}}'
./target/release/truso send counter "$AGENT" '{"Add":{"amount":3}}'
```

```text
sent partition=1 offset=0
sent partition=1 offset=1
sent partition=1 offset=2
```

Read the outputs. The agent puts out its new total after each command. `--max 3` stops after three outputs, and
`--timeout 60` after 60 seconds:

```bash
./target/release/truso outputs counter --agent "$AGENT" --max 3 --timeout 60
```

```text
demo-1798736097 seq=3 {"value":1}
demo-1798736097 seq=6 {"value":3}
demo-1798736097 seq=9 {"value":6}
```

`seq` is the position of the output in the agent's journal. Without `--max` and `--timeout` the command keeps following
new outputs. It always reads from the beginning, so if you stop it and start it again it prints the old outputs again.

## 5. Kill it

Kill the node with SIGKILL, which gives it no chance to shut down cleanly. Then send three more commands while no node
runs:

```bash
kill -9 "$COUNTER_PID"
./target/release/truso send counter "$AGENT" '{"Add":{"amount":4}}'
./target/release/truso send counter "$AGENT" '{"Add":{"amount":5}}'
./target/release/truso send counter "$AGENT" '{"Add":{"amount":6}}'
```

```text
sent partition=1 offset=3
sent partition=1 offset=4
sent partition=1 offset=5
```

Your shell may also report that the process was killed. The commands are in storage and wait there.

Now delete the node's local copy of the state too. Only the journal is left, as if the machine were gone:

```bash
rm -r "$TRUSO_TMP/counter"
```

Start the node again and ask for six outputs:

```bash
TRUSO_STATE_DIR="$TRUSO_TMP/counter" ./target/release/counter > "$TRUSO_TMP/counter.log" 2>&1 &
COUNTER_PID=$!
./target/release/truso outputs counter --agent "$AGENT" --max 6 --timeout 60
```

```text
demo-1798736097 seq=3 {"value":1}
demo-1798736097 seq=6 {"value":3}
demo-1798736097 seq=9 {"value":6}
demo-1798736097 seq=12 {"value":10}
demo-1798736097 seq=15 {"value":15}
demo-1798736097 seq=18 {"value":21}
```

The first three lines appear right away. The other three take a few seconds. A killed node does not say goodbye, so
storage keeps its partitions reserved until it has been silent for the liveness timeout. Only then does the new process
get them. The time counts from the node's last sign of life, so the longer you take to start it again, the less you wait.

In the recorded runs the sixth output came 3 seconds after the restart on Kafka, and 6 to 7 seconds after it on
PostgreSQL. This page sets the timeout to 6 seconds. The defaults are 45 seconds on Kafka and 10 seconds on PostgreSQL.

The total went on from 6 to 10, 15 and 21. The node had no copy of the 6: it read the journal and applied its events
again. A lost command, or one counted twice, would give other numbers. Read the outputs once more, for five seconds and
without `--max`, to see that no seventh arrives:

```bash
./target/release/truso outputs counter --agent "$AGENT" --timeout 5
```

```text
demo-1798736097 seq=3 {"value":1}
demo-1798736097 seq=6 {"value":3}
demo-1798736097 seq=9 {"value":6}
demo-1798736097 seq=12 {"value":10}
demo-1798736097 seq=15 {"value":15}
demo-1798736097 seq=18 {"value":21}
```

The journal has every step the agent took. Each command gives three records: the input, the agent's event, and the output.

```bash
./target/release/truso journal counter "$AGENT"
```

```text
1 InputReceived 2026-12-31T16:55:11.153Z cause=1:0 {"Add":{"amount":1}}
2 Event 2026-12-31T16:55:11.153Z cause=1:0 {"Added":{"amount":1}}
3 OutputEmitted 2026-12-31T16:55:11.153Z cause=1:0 {"value":1}
...
16 InputReceived 2026-12-31T16:55:17.519Z cause=1:5 {"Add":{"amount":6}}
17 Event 2026-12-31T16:55:17.519Z cause=1:5 {"Added":{"amount":6}}
18 OutputEmitted 2026-12-31T16:55:17.519Z cause=1:5 {"value":21}
```

Records 4 to 15 are left out here. `cause` is the partition and offset of the command that led to the record.

## 6. Kill it during an LLM call

An LLM call is harder, because it happens outside the journal. Truso writes the call to the journal first, as an
*intent*, and only then makes it. Start the `echo-llm` agent with a fake LLM that takes 3 seconds to answer:

```bash
export TRUSO_FAKE_LLM_DELAY_MS=3000
TRUSO_STATE_DIR="$TRUSO_TMP/echo-llm" ./target/release/echo-llm > "$TRUSO_TMP/echo-llm.log" 2>&1 &
ECHO_PID=$!
until ./target/release/truso owners echo-llm > /dev/null 2>&1; do sleep 1; done
```

If this does not return, look at `$TRUSO_TMP/echo-llm.log`.

Send a question, wait until the intent is in the journal, and kill the node before the answer comes. Paste these lines
together, because you have 3 seconds:

```bash
./target/release/truso send echo-llm "$AGENT" '{"Ask":{"text":"Are you still there?"}}'
until ./target/release/truso journal echo-llm "$AGENT" | grep -q LlmIntent; do sleep 0.2; done
kill -9 "$ECHO_PID"
```

```text
sent partition=1 offset=0
```

The journal has the intent and no result:

```bash
./target/release/truso journal echo-llm "$AGENT"
```

```text
1 InputReceived 2026-12-31T16:55:28.528Z cause=1:0 {"Ask":{"text":"Are you still there?"}}
2 LlmIntent 2026-12-31T16:55:28.528Z cause=1:0 call=demo-1798736097:2 {"model":"fake","messages":[{"role":"user","content":[{"type":"text","text":"Are you still there?"}]}],"max_tokens":1024}
```

Start the node again and wait for the answer. This time the local copy of the state stays. The node resumes from it, if
it matches the journal, and reads only the journal records after it:

```bash
TRUSO_STATE_DIR="$TRUSO_TMP/echo-llm" ./target/release/echo-llm > "$TRUSO_TMP/echo-llm.log" 2>&1 &
ECHO_PID=$!
./target/release/truso outputs echo-llm --agent "$AGENT" --max 1 --timeout 60
```

```text
demo-1798736097 seq=6 {"answer":"echo: Are you still there?"}
```

In the recorded runs this took 8 seconds from the restart on Kafka and 9 on PostgreSQL: the wait explained in step 5, and
the 3 seconds of the fake LLM. The new process found the intent without a result and made the call again. Check that
there is one answer, and one result in the journal:

```bash
./target/release/truso outputs echo-llm --agent "$AGENT" --timeout 5
./target/release/truso journal echo-llm "$AGENT"
```

```text
demo-1798736097 seq=6 {"answer":"echo: Are you still there?"}
1 InputReceived 2026-12-31T16:55:28.528Z cause=1:0 {"Ask":{"text":"Are you still there?"}}
2 LlmIntent 2026-12-31T16:55:28.528Z cause=1:0 call=demo-1798736097:2 {"model":"fake","messages":[{"role":"user","content":[{"type":"text","text":"Are you still there?"}]}],"max_tokens":1024}
3 InputReceived 2026-12-31T16:55:38.244Z cause=1:1 call=demo-1798736097:2 
4 LlmResult 2026-12-31T16:55:38.244Z cause=1:1 call=demo-1798736097:2 {"message":{"role":"assistant","content":[{"type":"text","text":"echo: Are you still there?"}]},"stop":{"type":"end_turn"},"usage":{"input_tokens":0,"output_tokens":0},"model":"fake","latency_ms":3003}
5 Event 2026-12-31T16:55:38.244Z cause=1:1 {"Answered":{"text":"echo: Are you still there?"}}
6 OutputEmitted 2026-12-31T16:55:38.244Z cause=1:1 {"answer":"echo: Are you still there?"}
```

What Truso promises here: after a crash or a takeover, a pending LLM call may be made again, and more than once after
several of them. Your provider may bill each one. The answer is journaled and delivered to the agent once.

## 7. The same over HTTP

`truso gateway` serves the agents over HTTP. It exits if an agent type is not set up yet, so start the node first; the
`counter` node of step 5 still runs. `--insecure-no-auth` turns authentication off. It is for local use only, and the
gateway refuses it on any address but a loopback one:

```bash
./target/release/truso gateway --insecure-no-auth --types counter --listen 127.0.0.1:8080 > "$TRUSO_TMP/gateway.log" 2>&1 &
GATEWAY_PID=$!
curl -sf --retry 30 --retry-delay 1 --retry-connrefused -o /dev/null http://127.0.0.1:8080/readyz
```

Send a command. With `wait=output` the answer comes when the agent has put something out. If that takes longer than 30
seconds, the answer is 202 with the status `pending`, and the command stays stored:

```bash
curl -s -w '\n' -H 'Content-Type: application/json' -d '{"Add":{"amount":7}}' "http://127.0.0.1:8080/v1/types/counter/agents/$AGENT/commands?wait=output"
```

```text
{"status":"accepted","partition":1,"offset":6,"seq":19,"output":{"agent_id":"demo-1798736097","seq":21,"codec":"json","partition":1,"offset":8,"payload":{"value":28}}}
```

It is the same agent, so the total goes from 21 to 28. Read its outputs, two per page:

```bash
curl -s -w '\n' "http://127.0.0.1:8080/v1/types/counter/agents/$AGENT/outputs?limit=2"
```

```text
{"items":[{"agent_id":"demo-1798736097","seq":3,"codec":"json","partition":1,"offset":0,"payload":{"value":1}},{"agent_id":"demo-1798736097","seq":6,"codec":"json","partition":1,"offset":1,"payload":{"value":3}}],"next":"o2","more":true}
```

`more` says that there may be more outputs. Pass the value of `next` as the parameter `cursor` to get them.

## 8. Where next

[Your first agent](first-agent.md) goes through the code of an agent that calls an LLM, tests it and runs it. It uses the
storage and the variables of this page, so read it before you clean up.

## 9. Clean up

Stop the three processes, wait until they have ended, and delete the temporary files:

```bash
kill "$GATEWAY_PID" "$ECHO_PID" "$COUNTER_PID"
wait "$GATEWAY_PID" "$ECHO_PID" "$COUNTER_PID"
rm -r "$TRUSO_TMP"
```

Remove the storage containers of this repository, Kafka and PostgreSQL, with all their data:

```bash
docker compose -p truso-dev -f deploy/docker-compose.yml --profile postgres down -v
```

---

The script `site/tests/quickstart.sh` runs every command of this page and of [Your first agent](first-agent.md), and checks
what they print. The outputs shown here are from one of its runs on Kafka. Last recorded result:

- Date: 2026-12-31. Commit of the runtime: `efae972`.
- Result: every step passed, twice on Kafka (4.4.0) and twice on PostgreSQL (17).
- Machine: laptop with an Apple M3 Max and 96 GB of memory, macOS, Docker 29.8.1.

Seconds per step in these runs, in whole seconds:

| Step | Kafka | PostgreSQL |
|---|---|---|
| 2. Start storage, images already pulled | 2 to 5 | 3 |
| 3. Build, nothing or little left to compile | 0 to 7 | 0 |
| 4. Run an agent | 4 to 6 | 1 |
| 5. Kill it | 10 to 11 | 11 to 12 |
| 6. Kill it during an LLM call | 17 | 15 to 16 |
| 7. The same over HTTP | 2 | 1 |
| Your first agent, tests already compiled or nearly | 15 to 28 | 8 |
| 9. Clean up, without removing the storage | 1 | 0 |
