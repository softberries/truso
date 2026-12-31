# Truso benchmarks

What durability costs per step in Truso, and what a crash costs, next to a
service that has none. The harness is `truso-bench`; it writes one JSON file per
run and renders a report from them.

No result is quoted here. Published results are in [`results/`](results/), each
a report with a directory of its raw files beside it.

## Run

Needs Rust, Docker with Compose, `git` and `ps`. Commit first and then build:
the commit is compiled into the binaries, and only results of binaries built
from the checked-out commit without changes can be published. The harness starts
the other binaries from its own directory, so build them all together.

```sh
cargo build --release -p truso-bench       # every binary; the harness starts the others
target/release/truso-bench up              # Kafka and PostgreSQL (compose project truso-bench)
target/release/truso-bench all             # step, agents, recovery, then report.md
target/release/truso-bench down            # removes the servers and their data
```

- `all --quick` runs small sizes to try the harness out. Quick results are
  marked, the report carries a banner, and `--publish` refuses them.
- `step`, `agents`, `recovery` run one scenario. `--variants` takes a comma list
  of `truso-kafka`, `truso-postgres`, `naive`, `floor`.
- `--out <dir>` chooses the results directory (default:
  `results/scratch/<UTC time>`, ignored by git). A scenario refuses a directory
  that holds its results already, `all` one that holds any.
- `report <dir>` writes `<dir>/report.md` again from the files and prints it.
  `report <dir> --publish <file>` also writes it to `<file>`; it refuses quick
  results, probes, changed tracked files (at the run or at the build), an unknown
  commit, binaries built from another commit than the checkout's, a debug build,
  and results in which Truso lost or repeated work. It also refuses a set with a
  missing or incomplete cell or a crash run that stopped early;
  `--allow-incomplete` publishes that with a banner that names what is missing.
- A failed run is added to `failures.log` in the results directory with its cell,
  variant, run and error; the report lists them. `machine.json` there holds the
  machine's 1-minute load average at the start and end of each scenario.
- Result files, `failures.log` and the report hold no path under a home
  directory, no absolute `--out` and no server address of the command line. The
  logs in `work/` may: do not publish those.
- `recovery` and `all` exit with code 3 if Truso lost or repeated work. `all`
  goes on after a failed scenario, lists what failed and exits non-zero.
- `--seed` (`recovery`, `all`) repeats the moments of the kills.
- `recovery --no-settle` is a probe of repeated crashes under sustained load: only
  the crash part is run, and each kill comes 5 s after the replacement of the one
  before is ready, without waiting for the backlog (`--seed` changes nothing
  then). After the last kill the load ends and everything sent is waited for or
  given up, and the damage is counted. A run in which the node ends by itself stops
  there and keeps its result. Commands without a completion that it had not waited
  for are then not counted, a note says how many they are, and if it had waited for
  none, `lost` is shown as not measured unless a loss was seen; so are the
  repeated calls if the stub cannot be asked. A probe writes its `report.md`
  itself, also if it failed. Its results are marked
  `"probe": true`, the report carries a banner and keeps them out of the
  tables of other results, and `--publish` refuses them, also with
  `--allow-incomplete`.
- `--max-concurrent-effects <n>` (every scenario) sets how many LLM and tool
  calls a Truso node runs at once; 0 is no limit, and without the option it is the
  runtime's default. The notes of each Truso result name the limit in effect. It
  does nothing to the baselines, and results with another limit than the default
  can be published.
- `--postgres-url` or `BENCH_POSTGRES_URL`, and `--kafka-bootstrap`, point at
  other servers. Sizes and settings of a Kafka broker are read only from the
  compose broker's container (sizes also from `--kafka-container`).

A full run (`all`) took 7 h 45 min on the machine of
[`results/2026-12-31-m3max.md`](results/2026-12-31-m3max.md), most of it in the
1 000 000 cells of `agents` and `recovery`.

## What is measured

| Scenario | Load | Figures and what they mean |
|---|---|---|
| `step` (overhead per step) | A plain step, and a step with one LLM call answered after 100 ms or at once. Paced: 200 commands/s for 30 s over 1000 agents. Peak: 20 000 commands over 1000 agents, unpaced | Paced: p50, p99 and max latency, counted from when a command was due; sends that started late. Peak: throughput only |
| `agents` (agents per node) | 10 000, 100 000 and 1 000 000 agents, each created by one step and then stepped once more | Peak resident memory of the node or service; size of the state file and of what the server stores; throughput of each pass |
| `recovery`, time | Journals of 10 000, 100 000 and 1 000 000 records over 100 agents; SIGKILL, replacement started at once | Time from the kill to the first output; for Truso also the wait until the new node owns the partitions, and the recovery itself. Truso with its old state directory and with an empty one |
| `recovery`, crash cost | 200 flows/s (LLM call, tool call with a side effect, LLM call) over 1000 agents; 20 kills | Commands lost or applied twice, side effects and LLM calls repeated, counted per command from the outputs and the tool's ledger; for Truso also acknowledged commands that completed only after they were sent again |

Each cell has one discarded warm-up run and then 3 (paced) or 5 measured runs;
cells of 1 000 000 have 3 and no warm-up; the crash part is one run of each
variant. The report shows `median [min-max]`, states the load of each scenario, and says
which variant had the lowest or highest median of the latency, throughput,
memory and recovery figures where everything compared has its planned runs.

The LLM and the tool are a local stub (`bench-stub`). No real provider is
called.

## The variants

| Variant | What it is |
|---|---|
| `truso-kafka`, `truso-postgres` | One node (`bench-node`) running the bench agent: redb state store in a state directory, 8 partitions, default batching and snapshot policy |
| `naive` | An HTTP service (`bench-naive`): one PostgreSQL row per agent, a pool of 16 connections, outside calls made first, then one atomic `UPDATE` (upsert) per step |
| `floor` | The same service with the counters in a hash map |

The naive service is what one might write first: not a strawman, and not a
replacement for Truso either. It has no journal, no command log, no
deduplication and sends no idempotency key with outside calls. A version that
passed the client's request id to the tool as an idempotency key would repeat no
side effect with this stub; this one is not that version. Its pool skips the
check of a connection before use that sqlx makes by default. A command is one
HTTP request whose response is the result, while Truso takes a command into its
storage and writes the result to an output stream.

## Limits

- One machine holds the driver, the stub, the node or service, Kafka and
  PostgreSQL. One Truso node (a second only as the replacement after a kill).
- `compose.yml` runs one Kafka broker with four settings away from Kafka's
  defaults: `group.initial.rebalance.delay.ms` 0 (default 3000),
  `offsets.topic.replication.factor` 1 (3),
  `transaction.state.log.replication.factor` 1 (3) and
  `transaction.state.log.min.isr` 1 (2). It sets no PostgreSQL setting.
- Truso runs with its default batching, snapshot policy and liveness timeouts
  (`--quick` shortens the timeout to 6 s); 8 partitions and the redb store with a
  state directory are the harness's choice.
- At those settings the broker does not fsync per write, while PostgreSQL does.
- Memory is that of the node or service process, not of the servers. Byte counts
  leave out write-ahead logs, Kafka indexes and Kafka's internal topics, and
  differ in what they count between variants.
- A command whose send failed is sent again, as a client does, so a request the
  baselines refused during an outage is not a loss. A command that Truso's storage
  acknowledged is sent again only after 60 s without any completion on a node that
  is ready; if it completes only then, that is counted as damage
  (`acked_completed_only_after_resend`). One that completes by itself after such a
  time cannot be told apart and would be counted too.
- The crash part waits after each kill until the backlog is worked off. It does
  not measure repeated crashes under a growing backlog, which overloaded Truso
  in a probe during development, of a build without a limit on concurrent
  effects. `recovery --no-settle` is a probe of that kind; what the limit changes
  there has not been measured at full size.
- No real LLM provider and no other product is compared.

## The other benchmarks here

- `truso-load <name> --agents N --commands M --rate R` loads a running counter
  agent type and prints one line of throughput and latency; see
  `src/bin/truso-load.rs`.
- `cargo bench -p truso-bench --bench store` (add `--features rocksdb` for
  RocksDB) times one batch write of the state store.

## What was verified

"Test" means an automated test of this crate, "run" a `--quick` run of `all` on
the compose servers (the last one on commit e9a0271, before the effect limit and
`--no-settle` existed), "read" a reading of the source. "Probe runs" are two runs
on the compose servers of a clean release build of commit 5d1bf0d:
`--quick recovery --no-settle --variants truso-postgres`, without
`--max-concurrent-effects` and with 0. Each made its 3 kills, exited with 0 and
counted no damage.

| Claim | How it was checked |
|---|---|
| `up`, `all --quick`, `report`, `down` work as listed; `--quick` results are refused by `--publish`; `all` refuses a directory that holds results | Run |
| A full run completes | One full run, on commit e9a0271, went through every scenario, but with one failed run: `recover-1000000-empty-dir` of `truso-postgres` has 1 of 3 runs |
| Quick results are marked, bannered and refused by `--publish`; so are changed tracked files, a debug build and damage to Truso | Test |
| `--publish` refuses an unknown commit | Read (`src/report.rs`) |
| It refuses binaries of another commit or built with changes, and an incomplete set without `--allow-incomplete`, which adds the banner | Test |
| The commit is compiled in | Read (`build.rs`), and run: `machine.json` of the quick run |
| `failures.log` gets a failed run, and the report lists it | Test (a crash run whose database is taken away; the list from given lines) |
| Load averages at the start and end of each scenario | Test, and run |
| No home path, absolute `--out` or server address in what is written | Test, and a search of the quick run's directory |
| An acknowledged command that completes only when sent again is damage; late outputs are not | Test with a fake target on a paused clock |
| `--variants`, `--seed`, single scenarios | Read (`src/bin/truso-bench.rs`); single scenarios are also run by tests through the library |
| A scenario refuses a directory that holds its results | Read (`src/scenario/mod.rs`) |
| Exit code 3 and `all` going on after a failure | Test of the exit code and the collected failures; the going on: read |
| Sizes, rates, run counts and kills of the table | Test (`the_sizes_are_those_of_the_plan` in each scenario); the sizes of a full run have not all been run |
| What each scenario reports | Read (`src/scenario/`), and the quick report for the quick sizes |
| Warm-ups left out, `median [min-max]` | Test |
| The report states each load and names the lowest or highest medians only with all planned runs | Test, and the quick report |
| Node settings (redb, 8 partitions, default batching and snapshots) | Read (`src/procs.rs`, `src/bin/bench-node.rs`) |
| Naive service: pool of 16, atomic upsert, calls before it, no idempotency key, pool check off | Read (`src/naive.rs`) |
| Its statements lose nothing under concurrency | Test (`tests/naive.rs`) |
| A keyed client would repeat no side effect with this stub | Read (`src/stub.rs`); no such baseline was run |
| Broker does not fsync per write, PostgreSQL does | PostgreSQL's `fsync` and `synchronous_commit` are read into each report; Kafka's flush behaviour is its documented default, not observed here |
| Byte counts leave out what is listed | Read (`src/sizes.rs`) |
| Overload without the wait between kills | Seen in a probe made during development, of a build without an effect limit; not reproduced by this harness: the probe runs (50 flows/s, 3 kills, 16 to 48 commands in flight at a kill) did not overload Truso, with the default limit or without one. No probe of full size and none on Kafka was run by hand |
| `recovery --no-settle` runs only the crash part, marks its result as a probe and says that no kill waited | Test (`tests/scenario_recovery.rs`, on the backend under test), and the probe runs |
| Its kills come 5 s after each replacement is ready, without a wait for the backlog | Read (`src/scenario/recovery.rs`); the time between the kills was not measured |
| It keeps its result if the node ends by itself, does not show `lost` as 0 if it waited for nothing, and says how many commands it did not count | Test (`tests/scenario_recovery_probe_broken_off.rs`: a node whose database is taken away; the losses of a run that breaks off in the closing round: on a paused clock with a fake target) |
| Without the stub's ledger the repeated calls are not measured and other damage still counts | Test of the parts (`src/scenario/recovery.rs`); no run without an answering stub was made |
| It writes `report.md`, also if it failed | The probe runs, without a failure; with one: read (`src/bin/truso-bench.rs`) |
| A probe is bannered, has tables of its own and is refused by `--publish`, also with `--allow-incomplete` | Test |
| `--max-concurrent-effects`: 0 is no limit, without it the runtime's default | Test (`tests/effect_limit.rs`) |
| It reaches the node, and the notes of Truso's results name the limit | The notes: the probe runs' reports, with 0 and without the option. The node's command line: seen with 0 only in a run of an uncommitted build before commit ad903eb. The notes also by test, in `recovery`; in `step` and `agents`: read |
| Results with another limit can be published | Read (`src/report.rs`): nothing there looks at the limit |
| `truso-load` and the `store` bench | Read; not run for this README |
| `git` and `ps` are needed | Read (`build.rs`, `src/machine.rs`, `src/procs.rs`): the commit is read with `git`, memory is sampled with `ps`; not tried without them |
| The LLM and the tool are the local stub, no real provider | Read (`src/procs.rs`, `src/stub.rs`): the node and the services are given the stub's address; network traffic was not observed |
| The default `--out` is under `results/scratch/`, ignored by git | Read (`src/bin/truso-bench.rs`, `.gitignore`); the run used `--out` |
| `--out` chooses the directory | Run |
| `--postgres-url`, `BENCH_POSTGRES_URL` | Test (the URL is not stored); pointing at another server: not verified |
| `--kafka-bootstrap` points at another broker, whose settings and sizes are then not read | Read (`src/machine.rs`, `src/bin/truso-bench.rs`); no other broker was used; that sizes are not read from another broker: not verified |
| `--kafka-container` names the container the sizes are read from | Read (`src/sizes.rs`); not run |
| The floor keeps its counters in a hash map | Read (`src/naive.rs`) |
| One Truso node, one machine | Read (`src/procs.rs`): one node process a stack, a replacement only after a kill |
| The four broker settings of `compose.yml`, their defaults, no PostgreSQL setting | Test (the file holds these four and no other but addressing); the defaults: read from the running broker's `kafka-configs.sh --describe --all`, once |
| Truso's defaults, 8 partitions, redb | Read (`src/procs.rs`): no batching, snapshot or liveness setting is passed outside `--quick` |
