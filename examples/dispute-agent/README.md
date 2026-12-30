# dispute-agent

A chargeback agent built on Truso, and a demo that breaks it on purpose.

A chargeback is a card payment that the cardholder disputes. The merchant can fight it with evidence, within a
deadline. A case is a few seconds of work spread over days: look things up, ask a model, wait for a person, file a
response that costs money if it is filed twice. The app runs one agent per chargeback. The demo runs the app on
three nodes, kills, freezes, wipes and upgrades them, and checks after each step what the outside world saw.

```sh
cd examples/dispute-agent/demo
./demo.sh postgres        # or: ./demo.sh kafka
```

It stops after each act for Enter; `--auto` does not stop. It needs Docker and bash, and nothing else on the host.
The model is scripted by default, so no key is needed and nothing is billed. Only `--llm` chooses a real one; a
`TRUSO_LLM` in your environment is ignored.

## What you will see

| Act | The problem | What the demo does | What is checked |
|---|---|---|---|
| 1 | The upstream delivers events twice | Sends 20 chargebacks twice each, shuffled | Each repeat is recognised by its idempotency key before the app's code runs; 20 cases, not 40 |
| 2 | A node dies in the middle of a call | `kill -9` while the carrier has not answered | Another node takes the partitions over and makes the lost lookups again; each case completes its evidence once |
| 3 | A frozen node wakes up and carries on | `docker pause`, takeover, `docker unpause` | No journal gap or doubled step; the old owner's late results are recorded and ignored |
| 4 | A response must not be filed twice | Kills one node after the card network filed the response and before the answer; then freezes a node before anything was filed | The new owner asks the network's status endpoint first: what was filed is not sent again, what was not is sent once |
| 5 | People answer late, or never | Stops and starts every node while cases wait for their merchant | Replies are taken, silent cases expire once, none early, none lost |
| 6 | A rebuild must not redo work | Wipes one node's disk | The state comes back from snapshots and the journal; the model, the carrier and the network are not called |
| 7 | Show me exactly what happened | Prints one case from its journal | Every step is there, once and in order, and agrees with what the outside received |
| 8 | Idle cases cost memory | Leaves the cases alone | They leave memory, and come back as they were when asked |
| 9 | A long conversation outgrows the context | Writes 8 notes on one case, then has the summary written again | The model gets a summary and the recent turns; the journal keeps every turn |
| 10 | Shipping a new version with open cases | Stops version 1, starts version 2 on the same data | Waiting and half-done cases go on; version 2 reads what version 1 wrote |
| 11 | Personal data in a log that keeps everything | Erases one case by deleting its key | Its journal can no longer be read; the other cases can |
| 12 | A leaked back-office token | Tries what the token should not do | It can reply, but not erase, not send commands, and not read the other agent type |

[`demo/WALKTHROUGH.md`](demo/WALKTHROUGH.md) is a script for presenting it.

### How the checks work

Every check prints what was expected, what was seen and where that was read. Where there is one, the source is a
witness outside Truso: `world`, the program that plays the carrier, the card network and the scripted model, keeps a
ledger of every request it receives. Where the only source is Truso's own journal, or the app's own account of
itself, the output says so.

A check ends as `PASS`, `FAIL` or `NOT EXERCISED`. The last means that the situation the check is about did not come
about, so nothing was proved. The exit code is 0 only if every act that was asked for ran to its end and every check
passed. All 12 acts make 46 checks with the scripted model and 45 with a real one.

## Running it

```text
./demo.sh <kafka|postgres> [--auto] [--llm scripted|anthropic|openai] [--big] [--keep]
./demo.sh down
```

| Option | Effect |
|---|---|
| `--auto` | Does not wait for Enter between acts |
| `--big` | Act 1 sends 100 chargebacks instead of 20 |
| `--keep` | Leaves the stack running afterwards; `./demo.sh down` removes it |
| `--llm` | See [A real model](#a-real-model) |

A run removes its containers, volumes and network when it ends, also after Ctrl-C. The images, the build cache and
`demo/out/timeline-<backend>.json` (the export of act 7, without cardholder data) stay. If `demo.sh` itself is
killed with `kill -9`, the stack stays; the next run refuses to start over it and names the command that removes it.

**Requirements.** Docker with Compose 2.20 or later. No port is published on the host. Tested with Docker Engine 29.8.1
and Compose 5.5.1; the driver's image carries a Docker 29 client. No other version was tried.

**On a slow machine** set `DEMO_TIME_FACTOR`, for example `DEMO_TIME_FACTOR=2 ./demo.sh postgres`: it multiplies the
driver's own deadlines. It does not scale the merchant's deadline (60 s), the tools' timeout (10 s) or the bound on a
model call (`DEMO_LLM_TIMEOUT_S`).

| | Measured on one Apple Silicon Mac (14 CPUs for Docker) |
|---|---|
| First build | 81 s, with the base images downloaded during it; expect more on a slower machine or connection |
| Whole run, `--auto` | 4 to 5 min on PostgreSQL, about 7 min on Kafka |
| Disk | images 212, 212 and 250 MB, plus 476 MB for PostgreSQL or 461 MB for Kafka; the build cache grew by about 2.8 GB, which may include other builds on the machine |

## The app

| Agent type | One per | Does |
|---|---|---|
| `dispute` | chargeback | Looks up the order, the shipment and a fraud score; has the model assess them; over 500.00, waits for the merchant with a deadline; files the response or accepts the loss |
| `merchant` | merchant | Is told by each dispute when it opens and closes; puts out a digest on a timer |

- The three lookups are declared `Idempotent`, so Truso may repeat them. Filing the response is `Queryable`: it is
  repeated only after the receiver has said that the first one did not happen.
- The model must answer by calling the app's `assess` tool with a decision, reasons and a draft. Any other answer,
  or none in time, sends the case to a person. The app does not guess.
- The cardholder's name is not sent to the model, not put out and not sent to other agents. Both agent types are
  encrypted, with one key per agent.
- The defaults are 7 days for the merchant and a daily digest. The demo sets 60 s and 30 s. These are settings, not
  a simulated clock.

| Path | What |
|---|---|
| `src/dispute.rs`, `src/merchant.rs`, `src/tools.rs` | The two agents and the tools: what you would write |
| `src/bin/node.rs` | The node: settings, storage, model provider |
| `src/bounded.rs` | The bound on how long one model call may take |
| `src/world.rs` | The outside world of the demo, with its ledger |
| `src/bin/feeder.rs` | The payment system, on the Rust client |
| `demo/portal/` | The merchant portal, on the TypeScript SDK |
| `demo/driver/` | The acts and their checks, on the Python SDK |

The agents do not depend on the backend. Both backends run the same binary and the same acts.

## A real model

```sh
ANTHROPIC_API_KEY=... ./demo.sh postgres --llm anthropic

OPENAI_API_KEY=... OPENAI_BASE_URL=https://api.openai.com/v1 TRUSO_MODEL=... ./demo.sh postgres --llm openai
```

**No real provider has been called yet.** The `openai` path was run against the demo's own `world` with a
placeholder key, and through a proxy that answered late or with 429. The `anthropic` path has not been run in the
demo at all.

- `TRUSO_MODEL` is optional for `anthropic`; the app's default is `claude-opus-5-5`. For `openai` it is required.
  `OPENAI_BASE_URL` is opened from inside a container, so `localhost` is not your machine.
- A run sends at least 122 chargebacks. That is about 138 model calls (derived from the 148 counted in a scripted
  run, which sends 10 more chargebacks). These add to it: `--big` (90 more chargebacks); act 3, which sends 10 more
  each time it repeats its fault, up to twice; acts 5, 7, 8, 10 and 12, which send their batch up to three times if
  the model is slow or no case waits for its merchant; notes that act 9 writes again; retries, up to 5 attempts per
  call; and calls made again after a takeover. All calls are billed to the key's owner.
- A call that has no answer after 60 s, retries included, has failed, and its case goes to a person
  (`DEMO_LLM_TIMEOUT_S` changes the bound).
- Refused or slow calls can end the run as `NOT EXERCISED`, with exit code 1. Act 4 needs cases that are fought, so
  a wrong key, or a model that fights few cases, ends the run there. Acts 5, 7, 8, 10 and 12 need cases that wait
  for their merchant, assessed close enough together for the 60 s deadline. Act 9 needs a new summary, which takes
  several calls one after the other, within 120 s (unit-tested, not observed).
- Cases that go to a person do not fail the run. Their number is printed.
- What the model was sent can then be read only from Truso's own journal, so the checks on it in acts 6 and 9 are
  marked "not independent".
- A provider's error text is kept only encrypted, in the case's journal and the record that brings it there. Truso
  removes exact copies of the key from it. If a provider quotes a masked piece of the key in an error, that piece can
  be read with the `truso` CLI, which decrypts the journal.
- The key is passed to the node containers by name. It stays in their settings, on Docker's disk and in `docker
  inspect`, until they are removed: at the end of the run or, with `--keep`, at `./demo.sh down`.

## Limits

Of Truso, as the demo shows them:

- **The upgrade has a short stop.** An old node cannot read what a new one writes, so old and new nodes cannot share
  an agent type. This is not a rolling upgrade.
- **Filing once depends on the receiver.** It needs a status endpoint, or a receiver that recognises a repeat.
  Without either, the call can only be declared at-most-once, and after a crash its outcome is unknown.
- **Model calls are at-least-once.** After a takeover a call can be made, and billed, again. One result counts.
- **A paused node can still hand over a result it already had.** It is recorded and ignored.
- **Idempotency keys are remembered per agent for 24 hours, and at most the last 1024.** These are defaults, set in
  the agent's code.
- **Erasure is not confidentiality.** The keys are stored beside the data. Erasing a case does not cover: its
  outputs; on Kafka, client commands and the deleted key itself, until compaction or retention removes them;
  messages already sent to another agent; blobs; and cells in the nodes' local stores.
- **Tokens are scoped by agent type only.** The back-office token can reply for the disputes of every merchant.
- **There is no query for an agent's state.** The app answers a `Report` command instead, and that is the app's own
  account.
- **A plain restart replays from the node's local store.** Snapshots are for a node that has none.

Of the demo:

- The driver container holds the Docker socket: that is how it kills and pauses nodes. Whoever controls that
  container controls Docker on the host.
- The stack is not a deployment example. Kafka is one broker, PostgreSQL trusts every connection inside the network,
  and the gateway speaks plain HTTP.
- Events come in through the HTTP gateway. Reading them from an existing Kafka topic is not built.

Not shown: MCP tools, asking another agent with a timeout, cancelling a timer.

## Tests

```sh
TRUSO_TEST_STORAGE=postgres cargo test -p dispute-agent    # or kafka
```

They start their own containers, so Docker must run.

## What was verified

Local runs, the last on 2026-12-30, on one Mac (Apple Silicon, Docker 29.8.1, Compose 5.5.1), at commit `c3cf7ed`
where a row says so and otherwise at `fca472d`, before the fixes of the final review. "Just before `fca472d`" means that
two small edits to the driver came after the run: a pause before a note is written again, with a real model only, and
the line wrapping of two texts. There was no CI run.

| Claim | How | Where |
|---|---|---|
| All 12 acts pass on PostgreSQL, 46 checks | At `c3cf7ed`, `./demo.sh postgres --auto`: exit 0, 271 s. Before, in a terminal, Enter pressed 11 times: exit 0, 292 s | `demo/` |
| All 12 acts pass on Kafka, 46 checks | At `c3cf7ed`, `./demo.sh kafka --auto`: exit 0, 412 s | `demo/` |
| An inherited `TRUSO_LLM` is ignored | At `c3cf7ed`: a test with a stand-in for `docker`; the PostgreSQL run above had `TRUSO_LLM=openai` set | `demo/driver/tests/` |
| `--big` works | `./demo.sh postgres --auto --big`: 46 checks passed, 212 chargebacks, 228 model calls, 289 s. Not run on Kafka | `demo/` |
| Nothing of the stack is left afterwards | Containers, volumes and networks with the project's label counted after the runs above: 0 | |
| A check fails when what it checks is broken | Faults planted during development, such as a new key per send, `Idempotent` instead of `Queryable`, an unencrypted type or a broken upcast. Many were run on PostgreSQL only. Two of the 46 checks have no recorded `FAIL`: act 2: the lookups were made again (the act ends before it when the partitions do not move); act 3: a late result was ignored (its plant ended `NOT EXERCISED`) | not in the repository |
| The `openai` path works end to end | Against `world` with a placeholder key: 45 checks passed on PostgreSQL, just before `fca472d`; on Kafka at commit `4aeb775`, not since | `demo/` |
| A slow or rate-limited model | A proxy before `world`, PostgreSQL only. 10% of calls refused for 60 s: exit 0, 7 cases to a person. Just before `fca472d`: with a further 20% late, exit 1, act 5 `NOT EXERCISED`; all refused, exit 1, act 4 `NOT EXERCISED` | not in the repository |
| 132 chargebacks and 148 model calls in a scripted run | Counted by the driver and by `world`, also at `c3cf7ed` | end of the output |
| Semantics of the tools, the defaults, what the model is sent | Read in the code; the tests of the app | `src/`, `tests/app.rs` |
| The app's tests pass on both backends | At `c3cf7ed`, `cargo test -p dispute-agent`: 57 passed, 1 ignored, on each | `tests/` |
| Build time, image sizes, cache | Measured once, at commit `6450024`; the sizes of the three built images were the same at `fca472d` | `demo/Dockerfile` |
| Ctrl-C removes the stack, also when pressed again during the removal | Ctrl-C typed in a pseudo-terminal, and SIGINT to the process group: exit 130, nothing left. At `6450024` and `2ac403b`, not repeated | `demo/demo.sh` |
| After `kill -9` the next run refuses, and `down` removes the stack | SIGKILL of the process group during a run. At `6450024` and `2ac403b`, not repeated | `demo/demo.sh` |
| Limits of Truso listed above | Read in the code; those the demo touches are printed by it | acts 1, 3, 4, 6, 10, 11, 12 |
| **Not run** | A real model provider; Linux or amd64; rootless Docker | |
