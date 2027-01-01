# starter

A small Truso agent to copy and change. It greets people: each command names a person, an LLM writes the
greeting, and the agent counts the greetings each person got.

| File | What it holds |
|---|---|
| `src/lib.rs` | The agent: its state, commands, events and outputs, and the functions `handle` and `apply`. Start here |
| `src/main.rs` | The node, `starter-node`: reads the settings and runs the agent. The variables are listed at the top |
| `tests/greeter.rs` | Tests of the agent in memory, and one of the running node on real storage |

## Run it

From the root of the repository, with Docker and Rust installed. Start Kafka and the node:

```sh
docker compose -p truso-dev -f deploy/docker-compose.yml up -d
export TRUSO_KAFKA_BOOTSTRAP=127.0.0.1:9092
TRUSO_PARTITIONS=4 cargo run -p starter
```

In a second terminal, send a command to the agent `lobby` and read the output:

```sh
export TRUSO_KAFKA_BOOTSTRAP=127.0.0.1:9092
cargo run -p truso-cli -- send greeter lobby '{"greet": "ada"}'
cargo run -p truso-cli -- outputs greeter --max 1
cargo run -p truso-cli -- journal greeter lobby
```

The last command prints the agent's journal: the command, the LLM call as recorded before it ran, its result, the
agent's events and the output. Ctrl-C stops the node. This removes the containers of the Compose file, Kafka and
PostgreSQL, with their networks, volumes and all data in them:

```sh
docker compose -p truso-dev -f deploy/docker-compose.yml --profile postgres down -v
```

The LLM is a fake that echoes the prompt, so no key is needed. `TRUSO_LLM=anthropic` or `TRUSO_LLM=openai`
chooses a real one; `src/main.rs` says which variables it needs. After a crash or a takeover a pending LLM call may be
made again (more than once after several); its answer is journaled and delivered once.

To run on PostgreSQL instead, start it in place of Kafka, and set these variables in both terminals in place of
`TRUSO_KAFKA_BOOTSTRAP`. The user and password are development-only values from the Compose file:

```sh
docker compose -p truso-dev -f deploy/docker-compose.yml up -d --wait postgres
export TRUSO_STORAGE=postgres
export TRUSO_POSTGRES_URL=postgres://truso:truso-dev@127.0.0.1:54329/truso
```

## Test it

```sh
cargo test -p starter
```

The test on real storage starts Kafka in a container of its own; with `TRUSO_TEST_STORAGE=postgres` it starts
PostgreSQL. The other tests need no Docker.

## Copy it

Copy this directory to a place outside the repository and give the package a new name in `Cargo.toml`. If you
rename the package, change `starter` in the `use starter::...` lines of `src/main.rs` and `tests/greeter.rs` too.

Then change the `path` of each Truso dependency in `Cargo.toml`, because `../../crates` no longer leads to them:
`truso-backends`, `truso-core`, `truso-effects`, `truso-runtime`, and `truso-testkit` under
`[dev-dependencies]`. Point them at your checkout of the repository:

```toml
truso-core = { path = "/path/to/truso/crates/truso-core" }
```

Once the repository is public, a git dependency works too, without a checkout:

```toml
truso-core = { git = "https://github.com/softberries/truso" }
```

Truso is not on crates.io yet.
