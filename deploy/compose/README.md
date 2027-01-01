# A Truso stack with Docker Compose

Two nodes of one agent, the HTTP gateway and a storage: Kafka or PostgreSQL, one server of either. All of it runs on
one machine, so it survives the loss of a node, not of the machine. The commands are for the root of the repository.

| Service | What it is | Reached from |
|---|---|---|
| `node-1`, `node-2` | Your node binary. They share the partitions of the agent type | nowhere: they open no port |
| `gateway` | `truso gateway`, plain HTTP with bearer tokens | `127.0.0.1:8080` of this machine |
| `kafka` or `postgres` | The storage, by the profile of the same name | the Compose network only |

Every command names the project, `-p truso-deploy`, so that Compose cannot take the containers of another project for
this one's. Keep it in.

It needs Docker with Compose 2.24.0 or later, the first version that lets `node.env` be missing
(`docker compose version`). It was run with Compose 5.5.1.

## Start it

1. Build the image. It holds your node binary and the `truso` CLI, and runs as uid 10001:

   ```sh
   docker build -f deploy/Dockerfile --build-arg PACKAGE=starter --build-arg BIN=starter-node -t truso-deploy/starter:latest .
   ```

2. Copy the settings, then edit `.env`. For Kafka nothing has to change. For PostgreSQL set `COMPOSE_PROFILES` and
   `TRUSO_STORAGE` to `postgres`, and `POSTGRES_PASSWORD` to the output of `openssl rand -hex 24`. While it is empty,
   PostgreSQL does not start:

   ```sh
   (umask 077 && cp deploy/compose/.env.example deploy/compose/.env)
   ```

3. Make a token for the gateway:

   ```sh
   docker run --rm --log-driver none truso-deploy/starter:latest truso gateway token
   ```

   It prints the token and its SHA-256. The token is shown this once and stored nowhere: give it to the caller. Put the
   hash in `deploy/compose/tokens.toml`:

   ```toml
   [[token]]
   name = "my-app"
   sha256 = "<the sha256 line>"
   roles = ["send", "read"]   # of send, read, reply, erase, admin; none includes another
   types = ["greeter"]        # or ["*"]
   ```

   The gateway runs as uid 10001 and must be able to read the file: on Linux, `chmod 644 deploy/compose/tokens.toml`.

4. Start the stack, and wait until the gateway is ready. It restarts until the nodes have set up the agent type. If
   something else uses port 8080, such as the gateway of the quickstart, set `TRUSO_GATEWAY_PORT` in `.env` to a free
   port first, and use that one below:

   ```sh
   docker compose -p truso-deploy -f deploy/compose/compose.yml up -d
   until curl -sf http://127.0.0.1:8080/readyz; do sleep 1; done
   ```

5. Send a command and read the output. `curl` reads the token from a file, as its command line is visible in the
   process list. Put this line in a file outside the repository that only you can read (`chmod 600`), here
   `~/.truso-curl`: `header = "Authorization: Bearer <token>"`. Then:

   ```sh
   curl -s -K ~/.truso-curl -H 'Content-Type: application/json' -d '{"greet": "ada"}' 'http://127.0.0.1:8080/v1/types/greeter/agents/lobby/commands?wait=output'
   curl -s -K ~/.truso-curl http://127.0.0.1:8080/v1/types/greeter/agents/lobby/outputs
   ```

See which node owns which partition, and the logs:

```sh
docker compose -p truso-deploy -f deploy/compose/compose.yml exec gateway truso owners greeter
docker compose -p truso-deploy -f deploy/compose/compose.yml logs node-1 node-2
```

## Your own agent

The build sees the Cargo workspace only: `crates/`, `examples/`, `benches/` and `proto/`. Put your package in a
directory of `examples/` or `crates/`, and build it once with `cargo build -p <package>`, which adds it to
`Cargo.lock`: the image build uses `--locked`. Then build the image with your `PACKAGE` and `BIN`, and set these in
`.env`:

| Variable | Value |
|---|---|
| `TRUSO_IMAGE` | The image's tag |
| `TRUSO_NODE_BIN` | The value of `BIN` |
| `TRUSO_GATEWAY_TYPES` | Your agent types, separated by commas |
| `TRUSO_PARTITIONS` | The partitions of the type. A node does not start with another number than the type was set up with |

`compose.yml` gives the binary the variables that `examples/starter/src/main.rs` reads, `TRUSO_STATE_DIR` and
`TRUSO_PARTITIONS` among them; yours has to read them too.

Every variable of `.env` reaches both nodes and the gateway. Settings of the nodes alone, such as `TRUSO_LLM` and the key
of an LLM provider, go into `node.env`, which the gateway does not get. The file is optional and git-ignored:

```sh
(umask 077 && cp deploy/compose/node.env.example deploy/compose/node.env)
```

## What the volumes hold

| Volume | Holds | If it is lost |
|---|---|---|
| `kafka-data` | Kafka's topics: commands, journal, snapshots, outputs | Everything is lost. Back it up |
| `postgres-data` | The PostgreSQL database with the same | Everything is lost. Back it up |
| `state-1`, `state-2` | The local state store of one node, in `/data/state` | Time, not data: the node rebuilds it from the snapshots and the journal in the storage |

Give each node a state volume of its own.

`docker compose -p truso-deploy -f deploy/compose/compose.yml down` removes the containers and keeps the volumes. With
`-v` it removes the volumes too, and with them all data.

## When a node dies

The other node takes over its partitions once it has been silent for the liveness timeout, rebuilds their agents and
goes on. The default is 45 s on Kafka and 10 s on PostgreSQL; `TRUSO_LIVENESS_TIMEOUT_MS` sets it. A node stopped with
`docker compose stop` leaves at once, so nothing waits for the timeout. An LLM call that was pending may be made again
(more than once after several crashes or takeovers); its answer is journaled and delivered once.

A node that exits by itself is restarted. One that was stopped or killed with `docker` stays down until the next
`up -d`. After a reboot, or a restart of Docker, every service that was running comes back by itself (restart policy
`unless-stopped`), provided that Docker itself starts at boot.

## Security

- **Kafka is plaintext only.** The settings that Truso reads from the environment have no TLS and no SASL. Keep the
  broker on a private network, as it is here.
- **PostgreSQL can use TLS.** Between the containers here it is not encrypted, as the server has no certificate. For a
  server elsewhere add `?sslmode=verify-full` to `TRUSO_POSTGRES_URL`: without it the client falls back to an
  unencrypted connection if the server offers no TLS. The server's certificate is then checked against Mozilla's list of
  certificate authorities, which is compiled into the binaries; the image's own certificates are not used for
  PostgreSQL. For any other authority, your own or a private one of a hosting provider, add `&sslrootcert=<path>`, with
  the file mounted into the nodes and the gateway.
- **The gateway speaks plain HTTP** and is published on `127.0.0.1`. Put a TLS proxy in front before others can reach it.
- **Tokens are stored as SHA-256 hashes**, in `tokens.toml` only. The gateway reads the file when it starts. After a
  change: `docker compose -p truso-deploy -f deploy/compose/compose.yml up -d --force-recreate --no-deps gateway`.
- **The database password is in `.env`** and in the environment of the containers, not in a command line or the image.
  Who may use Docker on this machine can read it with `docker inspect`. PostgreSQL takes `POSTGRES_PASSWORD` only when
  its volume is first set up; a later change in `.env` does not change it in the database.

## A storage elsewhere

Leave `COMPOSE_PROFILES` empty, and set `TRUSO_STORAGE` with `TRUSO_KAFKA_BOOTSTRAP` or `TRUSO_POSTGRES_URL`. Only the
nodes and the gateway start then. In the user name and password of a PostgreSQL URL, percent-encode the characters
`@`, `/`, `:`, `#`, `?`, `%` and `$` (`%24`): the first six have a meaning in a URL, and Compose takes `$` for the
start of a variable.

## What was checked

`deploy/compose/test.sh <kafka|postgres>` builds the image of `examples/starter`, starts this stack with the settings of `.env.example`, sends 20 commands,
kills `node-2` with SIGKILL while it still has commands to answer, sends 20 more, and checks that each of the 40 commands has
exactly one output; that `node-2` gets partitions back when it is started again; and that no token or password is in a
container's command or log or in the image's history. It uses the project `truso-deploy` and deletes it at the end, so
it refuses to run if the project, `.env`, `node.env` or `tokens.toml` exists.

| Statement | How it is known |
|---|---|
| Takeover after SIGKILL, one output for each command | `test.sh` |
| uid 10001; requests without a token are refused; the token is not in a log | `test.sh` |
| The gateway does not get the variables of `node.env` | `test.sh` |
| PostgreSQL does not start with an empty password | Run by hand |
| What comes back after a reboot or a restart of Docker | Docker's documentation of restart policies; not tried |
| A lost state volume is rebuilt with nothing missing | Run by hand on both storages |
| The commands of this page | Run by hand on both storages |
| A Compose older than 5.5.1 | The minimum version is from Docker's documentation; not tried |
| Linux hosts and amd64 images | Not tried: every run was on macOS on arm64 with Docker Desktop |
| A node refuses another number of partitions | Run by hand on both storages |
| Default liveness timeouts | Read in the code and in librdkafka's documentation |
| A stopped node leaves at once; the gateway reads the tokens file only when it starts | Read in the code |
| Kafka without TLS and SASL; the TLS options of PostgreSQL | Read in the code; TLS was not tried with this stack |
| An LLM call may be made again, its answer is delivered once | By design of the runtime; `test.sh` counts outputs, not calls |
