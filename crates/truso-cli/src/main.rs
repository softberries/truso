//! `truso`: a developer CLI for poking at a running Truso node.
//!
//! - `truso send <type> <agent-id> <json>` sends a command to an agent.
//! - `truso outputs <type>` follows the committed outputs of an agent type.
//! - `truso journal <type> <agent-id>` prints one agent's journal. A record
//!   whose payload is in the blob store prints `blob=<hash>:<size>` in place
//!   of it; with `--blob-dir <path>` the payload is read from the local blob
//!   store in that directory and printed instead.
//! - `truso dead <type>` prints the records the node dead-lettered: their
//!   position, reason, key and payload size; the payload itself only of a
//!   sealed dead letter it can open, as `decrypted="<text>"` (plaintext).
//! - `truso erase <type> <agent-id>` sends an agent the command that erases
//!   it; it does not wait for the erase.
//! - `truso reply <type> <agent-id> <wait-id> <json>` answers an open human
//!   wait; it does not wait.
//! - `truso regenerate <type> <agent-id> [--generator <name>]` sends an agent
//!   the command that regenerates its context view; it does not wait.
//! - `truso gateway --types <a,b> --tokens <file>` serves the HTTP gateway
//!   (`truso-gateway`) on `--listen` (default `127.0.0.1:8080`) until Ctrl-C
//!   or SIGTERM; `--insecure-no-auth` in place of `--tokens` turns
//!   authentication off, on a loopback address only. `truso gateway token`
//!   prints a new token and the hash the tokens file holds, and `truso gateway
//!   openapi` the OpenAPI document of the HTTP API; neither opens storage.
//!
//! For an encrypted agent type `journal` and `dead` open sealed payloads
//! and reasons with the agent's key, read from the key store. One that
//! cannot be opened prints as `<erased>` if the agent's journal holds an
//! `Erased` record, else as `<encrypted>`; ciphertext is never printed.
//! A record is sealed only if it carries its encryption marker (a journal
//! record's `encryption`, a dead letter's `truso-enc` or `truso-dead-enc`
//! header): a reason of an unmarked record is printed as it is, whatever
//! its prefix. The reason of an `InputRejected` or `ResultRejected` record
//! is a fixed runtime code and is not sealed, so it prints with or without
//! the key; journals written before that hold it sealed (`enc:` prefix),
//! and it is then opened or hidden like any other.
//!
//! Storage is chosen by `--storage` or `TRUSO_STORAGE` (through
//! `truso-backends`): `kafka`, the default, reached through `--bootstrap` or
//! `TRUSO_KAFKA_BOOTSTRAP`; or `postgres`, reached through `--postgres-url`
//! or `TRUSO_POSTGRES_URL`, in the schema `--postgres-schema` or
//! `TRUSO_POSTGRES_SCHEMA` (default `truso`). Each option sets only its own
//! backend's setting; `TRUSO_LIVENESS_TIMEOUT_MS` is read as the backends
//! read it.
//!
//! Human-readable results go to stdout, errors to stderr. Exit codes: 0 on
//! success, 1 on a runtime failure (storage unreachable, unknown agent type),
//! 2 on a usage error (bad arguments, unknown storage, a missing or invalid
//! storage setting such as no bootstrap address or database URL, invalid
//! JSON). No message names the database URL.

use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use truso_blob::{BlobRef, BlobStore, ObjectBlobStore};
use truso_core::{Envelope, Kind, Peer, reason_is_code};
use truso_crypt::{Aad, AgentKey, EncHeader, is_sealed_text, open, open_text};
use truso_gateway::{GatewayConfig, Tokens};
use truso_storage::{
    AgentKeys, DeadRecord, OutputMessage, Owner, Storage, StorageError, headers, partition_for,
};

/// Printed in place of a sealed payload or reason of an erased agent.
const ERASED: &str = "<erased>";
/// Printed in place of a sealed payload or reason that cannot be opened, of
/// an agent that is not erased: its key is missing, has another id, or the
/// value does not authenticate.
const ENCRYPTED: &str = "<encrypted>";

/// Variable naming the storage backend (`--storage`).
const STORAGE_ENV: &str = "TRUSO_STORAGE";
/// Variable holding the Kafka bootstrap servers (`--bootstrap`).
const KAFKA_BOOTSTRAP_ENV: &str = "TRUSO_KAFKA_BOOTSTRAP";
/// Variable holding the PostgreSQL database URL (`--postgres-url`).
const POSTGRES_URL_ENV: &str = "TRUSO_POSTGRES_URL";
/// Variable holding the PostgreSQL schema (`--postgres-schema`).
const POSTGRES_SCHEMA_ENV: &str = "TRUSO_POSTGRES_SCHEMA";

/// Poke at a locally running Truso node: send commands, follow outputs, print journals.
#[derive(Parser)]
#[command(name = "truso", version)]
struct Cli {
    /// Storage backend: `kafka` (the default) or `postgres`.
    #[arg(long, global = true, value_name = "BACKEND", env = STORAGE_ENV)]
    storage: Option<String>,
    /// Kafka bootstrap servers, `host:port[,host:port...]` (backend `kafka`).
    #[arg(long, global = true, value_name = "HOST:PORT", env = KAFKA_BOOTSTRAP_ENV)]
    bootstrap: Option<String>,
    /// PostgreSQL connection URL (backend `postgres`). Prefer the variable:
    /// a password given as an option is visible to other local users.
    #[arg(
        long,
        global = true,
        value_name = "URL",
        env = POSTGRES_URL_ENV,
        hide_env_values = true
    )]
    postgres_url: Option<String>,
    /// PostgreSQL schema holding Truso's tables (backend `postgres`); default `truso`.
    #[arg(long, global = true, value_name = "SCHEMA", env = POSTGRES_SCHEMA_ENV)]
    postgres_schema: Option<String>,
    /// Directory of a local blob store: `journal` prints the payloads it
    /// holds in place of their references.
    #[arg(long, global = true, value_name = "PATH")]
    blob_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Send a command to an agent; prints the partition and offset it was written to.
    Send {
        /// Agent type, as in the topic names `truso.<type>.commands`.
        r#type: String,
        /// Agent id; the record key.
        agent_id: String,
        /// Command payload: JSON, unless `--raw`.
        json: String,
        /// Caller-chosen command id (`truso-command-id` header).
        #[arg(long)]
        command_id: Option<String>,
        /// Send the payload as given, without checking that it is JSON.
        #[arg(long)]
        raw: bool,
    },
    /// Follow the committed outputs of an agent type, one line per record.
    Outputs {
        /// Agent type.
        r#type: String,
        /// Only show outputs of this agent.
        #[arg(long)]
        agent: Option<String>,
        /// Stop after this many shown records.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        max: Option<u64>,
        /// Stop after this many seconds.
        #[arg(long, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(1..))]
        timeout: Option<u64>,
    },
    /// Print one agent's committed journal in sequence order. A payload in
    /// the blob store prints as `blob=<hash>:<size>` unless `--blob-dir`
    /// names the store.
    Journal {
        /// Agent type.
        r#type: String,
        /// Agent id.
        agent_id: String,
        /// One JSON object per line instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Print the commands records the node could not process (the dead-letter
    /// topic), one line per record.
    Dead {
        /// Agent type.
        r#type: String,
    },
    /// Erase an agent: send it the command that erases it.
    ///
    /// Sends the agent a command with an empty payload and the header
    /// `truso-control: erase`, and prints the partition and offset it was
    /// written to. It does not wait for the erase: the agent is erased when
    /// the node that owns its partition processes the command, in order
    /// with the agent's other commands. Check with `truso journal <type>
    /// <agent-id>`: its last record is then `Erased`. An agent of a type
    /// that is not encrypted, and that has no key, is not erased: its
    /// journal then ends with `InputRejected` (reason `not_encrypted`).
    Erase {
        /// Agent type.
        r#type: String,
        /// Agent id.
        agent_id: String,
    },
    /// Regenerate an agent's context view: send it the command that does it.
    ///
    /// Sends the agent a command with an empty payload and the header
    /// `truso-control: regenerate` (plus `truso-generator: <name>` with
    /// `--generator`), and prints the partition and offset it was written
    /// to. It does not wait: the node that owns the agent's partition runs
    /// the regeneration and journals the outcome. See it in `truso journal
    /// <type> <agent-id>`: a success is an `LlmResult` record followed by a
    /// `ContextViewUpdated` record; a failure is an `LlmFailed` record with
    /// one of the reasons below. An `LlmResult` with no `ContextViewUpdated`
    /// after it means the node could not use the result (the generator was
    /// no longer registered when it arrived). A regeneration re-run after a
    /// crash may be billed again.
    ///
    /// Rejected, as `InputRejected`: `no_view`, `unknown_generator`,
    /// `compaction_running`. Failed, as `LlmFailed`: `journal_truncated`,
    /// `journal_unreadable`, `summary_unusable`, `unknown_generator`,
    /// `key_missing`, `nothing_to_summarise`, `provider_failed`.
    Regenerate {
        /// Agent type.
        r#type: String,
        /// Agent id.
        agent_id: String,
        /// Name of the summariser to use; default: the policy's summariser.
        #[arg(long)]
        generator: Option<String>,
    },
    /// Answer an open human wait: send the agent the reply.
    ///
    /// Sends the agent a command with the reply JSON as payload and the
    /// headers `truso-kind: human_input` and `truso-wait-id: <wait id>`, and
    /// prints the partition and offset it was written to. It does not wait:
    /// the node that owns the agent's partition delivers the reply when it
    /// processes the command. A wait id looks like `<agent id>:w<n>`. The
    /// command does not check that the wait is open: a reply to a wait that
    /// is not open (answered, timed out, or never opened) is journaled as
    /// `InputRejected` with reason `wait_not_open`. A reply the agent
    /// rejects (for example, one it cannot parse) leaves the wait open, so
    /// the wait can be answered again. See the outcome in `truso journal
    /// <type> <agent-id>`: a delivered reply is followed by a `WaitClosed`
    /// record.
    Reply {
        /// Agent type.
        r#type: String,
        /// Agent id.
        agent_id: String,
        /// Wait id, as in the agent's `WaitOpened` record.
        wait_id: String,
        /// The reply: JSON.
        json: String,
    },
    /// Print which node owns each partition of an agent type, as the nodes
    /// published it: one `partition  node_id  address` line per partition,
    /// sorted by partition. A hint: a dead node stays listed until its
    /// partition is taken over.
    Owners {
        /// Agent type.
        r#type: String,
    },
    /// Serve the HTTP gateway until Ctrl-C or SIGTERM.
    ///
    /// Speaks plain HTTP: beyond loopback, put a TLS proxy in front.
    Gateway(GatewayArgs),
}

#[derive(Args)]
struct GatewayArgs {
    #[command(subcommand)]
    action: Option<GatewayAction>,
    /// Address to listen on.
    #[arg(long, value_name = "ADDR", default_value_t = GatewayConfig::default().listen)]
    listen: SocketAddr,
    /// Tokens file (TOML): who may call, with which roles, on which types.
    #[arg(long, value_name = "FILE")]
    tokens: Option<PathBuf>,
    /// Agent types to serve, separated by commas; each must be set up.
    #[arg(long, value_name = "TYPE", value_delimiter = ',')]
    types: Vec<String>,
    /// Serve without authentication: every request may do everything.
    /// Refused unless `--listen` is a loopback address.
    #[arg(long, conflicts_with = "tokens")]
    insecure_no_auth: bool,
}

#[derive(Subcommand)]
enum GatewayAction {
    /// Print a new token and its hash for the tokens file. The token is
    /// not stored: this is the only time it is shown.
    Token,
    /// Print the OpenAPI document of the HTTP API.
    Openapi,
}

/// A mistake in how the tool was invoked; exits with code 2.
#[derive(Debug)]
struct Usage(String);

impl std::fmt::Display for Usage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Usage {}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let serves = matches!(cli.command, Command::Gateway(_));
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("truso: cannot start: {e}");
            return ExitCode::from(1);
        }
    };
    let result = runtime.block_on(run(cli));
    if serves {
        // Dropping the runtime would wait for blocking storage calls still
        // running, and a stop signal would then take as long as they do.
        runtime.shutdown_timeout(Duration::from_secs(1));
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) if is_broken_pipe(&e) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("truso: {e:#}");
            if e.is::<Usage>() {
                ExitCode::from(2)
            } else {
                ExitCode::from(1)
            }
        }
    }
}

/// Whether the reader of our stdout went away (`truso journal | head`); not a failure.
fn is_broken_pipe(e: &anyhow::Error) -> bool {
    e.downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == io::ErrorKind::BrokenPipe)
}

/// The storage `--storage` / `TRUSO_STORAGE` selects (unset: Kafka), from
/// `truso-backends`, with each backend option standing in for its own
/// variable; a missing or invalid setting is a usage error.
async fn storage(cli: &Cli) -> anyhow::Result<Arc<dyn Storage>> {
    let var = |key: &str| match key {
        STORAGE_ENV => cli.storage.clone(),
        KAFKA_BOOTSTRAP_ENV => cli.bootstrap.clone(),
        POSTGRES_URL_ENV => cli.postgres_url.clone(),
        POSTGRES_SCHEMA_ENV => cli.postgres_schema.clone(),
        other => std::env::var(other).ok(),
    };
    truso_backends::from_vars(var).await.map_err(|e| match e {
        StorageError::Config(msg) => Usage(format!(
            "{msg} (storage options: --storage, --bootstrap for kafka, \
             --postgres-url and --postgres-schema for postgres)"
        ))
        .into(),
        other => anyhow::Error::from(other).context("cannot open the storage"),
    })
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    // `gateway` checks its arguments before anything is opened.
    if let Command::Gateway(args) = &cli.command {
        return gateway(&cli, args).await;
    }
    let blobs = cli.blob_dir.as_deref().map(blob_store).transpose()?;
    let storage = storage(&cli).await?;
    let s = storage.as_ref();
    match cli.command {
        Command::Send {
            r#type,
            agent_id,
            json,
            command_id,
            raw,
        } => send(s, &r#type, &agent_id, &json, command_id.as_deref(), raw).await,
        Command::Outputs {
            r#type,
            agent,
            max,
            timeout,
        } => outputs(s, &r#type, agent.as_deref(), max, timeout).await,
        Command::Journal {
            r#type,
            agent_id,
            json,
        } => journal(s, blobs.as_ref(), &r#type, &agent_id, json).await,
        Command::Dead { r#type } => dead(s, &r#type).await,
        Command::Erase { r#type, agent_id } => erase(s, &r#type, &agent_id).await,
        Command::Regenerate {
            r#type,
            agent_id,
            generator,
        } => regenerate(s, &r#type, &agent_id, generator.as_deref()).await,
        Command::Reply {
            r#type,
            agent_id,
            wait_id,
            json,
        } => reply(s, &r#type, &agent_id, &wait_id, &json).await,
        Command::Owners { r#type } => owners(s, &r#type).await,
        Command::Gateway(_) => unreachable!("handled above"),
    }
}

/// `truso gateway`, `truso gateway token` and `truso gateway openapi`.
async fn gateway(cli: &Cli, args: &GatewayArgs) -> anyhow::Result<()> {
    if let Some(GatewayAction::Token) = args.action {
        let (token, sha256) = truso_gateway::new_token();
        writeln!(io::stdout().lock(), "token: {token}\nsha256: {sha256}")?;
        return Ok(());
    }
    if let Some(GatewayAction::Openapi) = args.action {
        let document = serde_json::to_string_pretty(&truso_gateway::openapi_document())?;
        writeln!(io::stdout().lock(), "{document}")?;
        return Ok(());
    }
    let config = gateway_config(args)?;
    let storage = storage(cli).await?;
    log_gateway_events();
    let mut stop = Box::pin(stop_requested());
    // Poll once, so the signal handlers are installed before the gateway
    // answers anyone.
    tokio::select! {
        biased;
        r = &mut stop => return r,
        () = std::future::ready(()) => {}
    }
    let shutdown = async move {
        if let Err(e) = stop.await {
            eprintln!("truso: {e:#}");
        }
    };
    truso_gateway::serve(storage, config, shutdown)
        .await
        .context("gateway")
}

/// Prints the gateway's own events to stderr, and no other crate's: the
/// storage backends log backend error text, which the gateway must not.
fn log_gateway_events() {
    use tracing_subscriber::filter::{LevelFilter, Targets};
    use tracing_subscriber::prelude::*;

    let ours = Targets::new().with_target("truso_gateway", LevelFilter::INFO);
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_writer(io::stderr))
        .with(ours)
        .init();
}

/// The gateway's configuration from its options; a usage error if they do not
/// make one.
fn gateway_config(args: &GatewayArgs) -> anyhow::Result<GatewayConfig> {
    let tokens = match &args.tokens {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| Usage(format!("--tokens {}: {e}", path.display())))?;
            Some(Tokens::from_toml(&text).map_err(|e| Usage(e.to_string()))?)
        }
        None if args.insecure_no_auth => None,
        None => {
            return Err(Usage(
                "give --tokens <file>, or --insecure-no-auth to serve without authentication"
                    .to_owned(),
            )
            .into());
        }
    };
    if args.types.is_empty() {
        return Err(Usage("give --types <a,b>: the agent types to serve".to_owned()).into());
    }
    Ok(GatewayConfig {
        listen: args.listen,
        types: args.types.clone(),
        tokens,
        ..GatewayConfig::default()
    })
}

async fn send(
    storage: &dyn Storage,
    name: &str,
    agent_id: &str,
    payload: &str,
    command_id: Option<&str>,
    raw: bool,
) -> anyhow::Result<()> {
    if !raw && let Err(e) = serde_json::from_str::<Value>(payload) {
        return Err(Usage(format!(
            "<json> is not valid JSON ({e}); pass --raw to send it as given"
        ))
        .into());
    }
    // Sending to a type that is not set up could create it with a default
    // layout (Kafka auto-creates the topic); fail instead.
    storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let sink = storage.command_sink(name)?;
    let mut extra = Vec::new();
    if let Some(id) = command_id {
        extra.push((headers::COMMAND_ID, id));
    }
    let (partition, offset) = sink.send(agent_id, payload.as_bytes(), &extra).await?;
    println!("sent partition={partition} offset={offset}");
    Ok(())
}

/// Sends `agent_id` of type `name` an erase order; does not wait for it.
async fn erase(storage: &dyn Storage, name: &str, agent_id: &str) -> anyhow::Result<()> {
    storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let sink = storage.command_sink(name)?;
    let control = [(headers::CONTROL, headers::CONTROL_ERASE)];
    let (partition, offset) = sink.send(agent_id, &[], &control).await?;
    println!("erase command sent to {name}/{agent_id} (partition {partition}, offset {offset})");
    Ok(())
}

/// Sends `agent_id` of type `name` a regenerate order, with `generator` if
/// given; does not wait for it.
async fn regenerate(
    storage: &dyn Storage,
    name: &str,
    agent_id: &str,
    generator: Option<&str>,
) -> anyhow::Result<()> {
    storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let sink = storage.command_sink(name)?;
    let mut extra = vec![(headers::CONTROL, headers::CONTROL_REGENERATE)];
    if let Some(generator) = generator {
        extra.push((headers::GENERATOR, generator));
    }
    let (partition, offset) = sink.send(agent_id, &[], &extra).await?;
    println!(
        "regenerate command sent to {name}/{agent_id} (partition {partition}, offset {offset})"
    );
    Ok(())
}

/// Sends `agent_id` of type `name` the reply `payload` to the wait `wait_id`,
/// as `CommandClient::reply` does; does not wait for it or check the wait.
async fn reply(
    storage: &dyn Storage,
    name: &str,
    agent_id: &str,
    wait_id: &str,
    payload: &str,
) -> anyhow::Result<()> {
    // Never echo the payload: it is a human's answer.
    if let Err(e) = serde_json::from_str::<Value>(payload) {
        return Err(Usage(format!("<json> is not valid JSON ({e})")).into());
    }
    storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let sink = storage.command_sink(name)?;
    let extra = [
        (headers::KIND, headers::KIND_HUMAN_INPUT),
        (headers::WAIT_ID, wait_id),
    ];
    let (partition, offset) = sink.send(agent_id, payload.as_bytes(), &extra).await?;
    println!(
        "reply sent to {name}/{agent_id} wait {wait_id} (partition {partition}, offset {offset})"
    );
    Ok(())
}

async fn outputs(
    storage: &dyn Storage,
    name: &str,
    agent: Option<&str>,
    max: Option<u64>,
    timeout: Option<u64>,
) -> anyhow::Result<()> {
    let mut tail = storage
        .outputs(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let follow = async {
        let mut shown = 0u64;
        loop {
            let m = tail.next().await?;
            if agent.is_some_and(|a| a != m.agent_id) {
                continue;
            }
            writeln!(io::stdout().lock(), "{}", output_line(&m))?;
            shown += 1;
            if max.is_some_and(|max| shown >= max) {
                return anyhow::Ok(());
            }
        }
    };
    let deadline = async {
        match timeout {
            Some(s) => tokio::time::sleep(Duration::from_secs(s)).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        r = follow => r,
        () = deadline => Ok(()),
        r = stop_requested() => r,
    }
}

/// Resolves when the process is asked to stop: on Ctrl-C (SIGINT) and, on
/// Unix, on SIGTERM. Fails if a handler cannot be installed.
async fn stop_requested() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).context("cannot listen for SIGTERM")?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => r.context("cannot listen for Ctrl-C"),
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .context("cannot listen for Ctrl-C")
}

/// The local blob store in `dir`, which must exist: the CLI only reads it.
fn blob_store(dir: &Path) -> anyhow::Result<ObjectBlobStore> {
    if !dir.is_dir() {
        return Err(Usage(format!("--blob-dir {} is not a directory", dir.display())).into());
    }
    ObjectBlobStore::local(dir).with_context(|| format!("blob store in {}", dir.display()))
}

async fn journal(
    storage: &dyn Storage,
    blobs: Option<&ObjectBlobStore>,
    name: &str,
    agent_id: &str,
    as_json: bool,
) -> anyhow::Result<()> {
    let partitions = storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let partition = partition_for(agent_id, partitions);
    let mut records: Vec<_> = storage
        .reader()
        .read_partition(name, partition, 0)
        .await?
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == agent_id)
        .collect();
    records.sort_by_key(|env| env.seq);
    if let Some(blobs) = blobs {
        for env in &mut records {
            resolve(blobs, env)
                .await
                .with_context(|| format!("payload of seq {}", env.seq))?;
        }
    }
    let erased = records.iter().any(|env| env.kind() == Kind::Erased);
    let keys = if !erased && records.iter().any(|env| env.encryption.is_some()) {
        storage
            .keys()
            .load(name, partition)
            .await
            .with_context(|| format!("keys of agent type {name}"))?
    } else {
        AgentKeys::new()
    };
    let mut out = io::stdout().lock();
    for env in &mut records {
        let hidden = reveal(&keys, erased, env);
        if as_json {
            writeln!(out, "{}", journal_json(env, hidden)?)?;
        } else {
            writeln!(out, "{}", journal_line(env, hidden)?)?;
        }
    }
    Ok(())
}

/// Opens the sealed payload and reason of journal record `env` in place,
/// with its agent's key in `keys`, and clears its `encryption`. Returns the
/// placeholder to print in place of both instead, `env` unchanged:
/// [`ERASED`] if its agent is `erased`, else [`ENCRYPTED`] if the agent has
/// no key or a value does not open with it (another key sealed it, or it
/// was altered).
///
/// Only the marker says a record is sealed: a record without `encryption`
/// is left as it is, whatever its reason's prefix. A marked rejection record
/// may still hold its reason in plaintext ([`is_plain_code`]), which is left
/// as it is. A payload still in the blob store is left as it is (its
/// reference is printed).
fn reveal(keys: &AgentKeys, erased: bool, env: &mut Envelope) -> Option<&'static str> {
    let enc = env.encryption.as_ref()?;
    if erased {
        return Some(ERASED);
    }
    let opened = keys.get(&env.agent_id).and_then(|key| {
        let (agent_id, seq, kind) = (env.agent_id.as_str(), env.seq, env.kind);
        let payload = match &env.blob {
            Some(_) => None,
            None => {
                let aad = Aad::Journal {
                    agent_id,
                    seq,
                    kind,
                };
                Some(open(key, &aad, &enc.nonce, &env.payload).ok()?)
            }
        };
        let reason = match env.reason.as_deref() {
            None => None,
            Some(code) if is_plain_code(env.kind(), code) => Some(code.to_owned()),
            Some(sealed) => {
                let aad = Aad::Reason {
                    agent_id,
                    seq,
                    kind,
                };
                Some(open_text(key, &aad, sealed).ok()?)
            }
        };
        Some((payload, reason))
    });
    let Some((payload, reason)) = opened else {
        return Some(ENCRYPTED);
    };
    if let Some(payload) = payload {
        env.payload = payload;
    }
    env.reason = reason;
    env.encryption = None;
    None
}

/// Whether `reason`, on a journal record of `kind`, is a rejection's fixed
/// code left in plaintext ([`reason_is_code`]) rather than sealed text, as
/// journals written before codes stayed plaintext hold it.
fn is_plain_code(kind: Kind, reason: &str) -> bool {
    reason_is_code(kind) && !is_sealed_text(reason)
}

async fn dead(storage: &dyn Storage, name: &str) -> anyhow::Result<()> {
    let records = storage
        .reader()
        .read_dead(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let mut homes = Homes::default();
    let mut out = io::stdout().lock();
    for rec in &records {
        let shown = match sealed_dead(rec) {
            Some(seal) => Some(open_dead(storage, name, &mut homes, rec, &seal).await?),
            None => None,
        };
        writeln!(out, "{}", dead_line(rec, shown.as_deref()))?;
    }
    Ok(())
}

/// How a dead letter's payload is sealed, by the header that marks it.
enum DeadSeal {
    /// As an effect outcome ([`headers::ENC`]): bound to its agent and call id.
    Outcome(EncHeader),
    /// As a dead letter ([`headers::DEAD_ENC`]): bound to its agent and
    /// source position.
    Dead(EncHeader),
    /// A marker header that does not parse.
    Unreadable,
}

/// The last value of header `name` of `rec`.
fn header<'a>(rec: &'a DeadRecord, name: &str) -> Option<&'a [u8]> {
    rec.headers
        .iter()
        .rev()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_slice())
}

/// How the payload of `rec` is sealed; `None` if it has no payload or no
/// marker header ([`headers::ENC`], else [`headers::DEAD_ENC`]).
fn sealed_dead(rec: &DeadRecord) -> Option<DeadSeal> {
    if rec.payload.is_empty() {
        return None;
    }
    let parse = |value: &[u8]| {
        std::str::from_utf8(value)
            .ok()
            .and_then(|v| EncHeader::parse(v).ok())
    };
    if let Some(value) = header(rec, headers::ENC) {
        return Some(parse(value).map_or(DeadSeal::Unreadable, DeadSeal::Outcome));
    }
    let value = header(rec, headers::DEAD_ENC)?;
    Some(parse(value).map_or(DeadSeal::Unreadable, DeadSeal::Dead))
}

/// What `dead` read of the home partitions of dead letters' agents: per
/// partition, the keys and the agents with an `Erased` record.
#[derive(Default)]
struct Homes(HashMap<i32, (AgentKeys, HashSet<String>)>);

/// What `truso dead` prints of sealed dead letter `rec`: its payload,
/// opened with the key its agent holds in its home partition, as
/// `decrypted="<text>"`; else [`ERASED`] if the agent's journal holds an
/// `Erased` record, or [`ENCRYPTED`].
async fn open_dead(
    storage: &dyn Storage,
    name: &str,
    homes: &mut Homes,
    rec: &DeadRecord,
    seal: &DeadSeal,
) -> anyhow::Result<String> {
    let Some(agent) = rec.key.as_deref().and_then(|k| std::str::from_utf8(k).ok()) else {
        return Ok(ENCRYPTED.to_owned());
    };
    let partitions = storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let home = partition_for(agent, partitions);
    if let std::collections::hash_map::Entry::Vacant(slot) = homes.0.entry(home) {
        let keys = storage
            .keys()
            .load(name, home)
            .await
            .with_context(|| format!("keys of agent type {name}"))?;
        let erased = storage
            .reader()
            .read_partition(name, home, 0)
            .await?
            .into_iter()
            .filter(|(_, env)| env.kind() == Kind::Erased)
            .map(|(_, env)| env.agent_id)
            .collect();
        slot.insert((keys, erased));
    }
    let (keys, erased) = &homes.0[&home];
    if erased.contains(agent) {
        return Ok(ERASED.to_owned());
    }
    let opened = keys
        .get(agent)
        .and_then(|key| open_dead_payload(key, agent, rec, seal));
    Ok(opened.map_or_else(
        || ENCRYPTED.to_owned(),
        |plain| format!("decrypted={:?}", String::from_utf8_lossy(&plain)),
    ))
}

/// The payload of dead letter `rec` of `agent`, opened with `key`; `None`
/// if the marker does not parse or the payload does not open (another key
/// sealed it, or it was altered).
fn open_dead_payload(
    key: &AgentKey,
    agent: &str,
    rec: &DeadRecord,
    seal: &DeadSeal,
) -> Option<Vec<u8>> {
    match seal {
        DeadSeal::Outcome(enc) => {
            let call_id = std::str::from_utf8(header(rec, headers::CALL_ID)?).ok()?;
            let aad = Aad::Outcome {
                agent_id: agent,
                call_id,
            };
            open(key, &aad, &enc.nonce, &rec.payload).ok()
        }
        DeadSeal::Dead(enc) => {
            let aad = Aad::Dead {
                agent_id: agent,
                partition: rec.partition,
                offset: rec.offset,
            };
            open(key, &aad, &enc.nonce, &rec.payload).ok()
        }
        DeadSeal::Unreadable => None,
    }
}

async fn owners(storage: &dyn Storage, name: &str) -> anyhow::Result<()> {
    storage
        .partition_count(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let map = storage.owners().load().await?;
    let mut owned: Vec<_> = map
        .into_iter()
        .filter(|((n, _), _)| n == name)
        .map(|((_, p), owner)| (p, owner))
        .collect();
    owned.sort_by_key(|(p, _)| *p);
    let mut out = io::stdout().lock();
    for (p, owner) in &owned {
        writeln!(out, "{}", owner_line(*p, owner))?;
    }
    Ok(())
}

/// `<partition>  <node id>  <address>`, with `-` for an empty address.
fn owner_line(partition: i32, owner: &Owner) -> String {
    let address = if owner.address.is_empty() {
        "-"
    } else {
        &owner.address
    };
    format!("{partition}  {}  {address}", owner.node_id)
}

/// `partition=<p> offset=<o> reason=<reason> key=<"key"|none> payload=<n> bytes`,
/// then ` truncated=<original length>` if the record was written without its
/// payload, then ` <shown>` for a sealed payload ([`open_dead`]); the key
/// as UTF-8 with invalid bytes replaced, Debug-quoted.
fn dead_line(rec: &DeadRecord, shown: Option<&str>) -> String {
    let key = rec.key.as_deref().map_or_else(
        || "none".to_owned(),
        |k| format!("{:?}", String::from_utf8_lossy(k)),
    );
    let truncated = rec
        .truncated
        .map_or_else(String::new, |n| format!(" truncated={n}"));
    let shown = shown.map_or_else(String::new, |s| format!(" {s}"));
    format!(
        "partition={} offset={} reason={} key={key} payload={} bytes{truncated}{shown}",
        rec.partition,
        rec.offset,
        rec.reason,
        rec.payload.len()
    )
}

/// `<agent-id> seq=<n> <payload>`.
fn output_line(m: &OutputMessage) -> String {
    format!(
        "{} seq={} {}",
        m.agent_id,
        m.seq,
        render_payload(&m.payload, &m.codec)
    )
}

/// Reads the payload `env.blob` names from `blobs` into `env.payload` and
/// clears the reference; does nothing to a record without one.
async fn resolve(blobs: &ObjectBlobStore, env: &mut Envelope) -> anyhow::Result<()> {
    let Some(wire) = &env.blob else {
        return Ok(());
    };
    let hash: [u8; 32] = wire
        .hash
        .as_slice()
        .try_into()
        .map_err(|_| anyhow!("blob hash of {} bytes, expected 32", wire.hash.len()))?;
    let blob = BlobRef {
        hash,
        size: wire.size,
        media_type: wire.media_type.clone(),
    };
    env.payload = blobs.get(&blob).await?;
    env.blob = None;
    Ok(())
}

/// `<seq> <Kind> <time> cause=<partition>:<offset> [call=<id>]
/// [peer=<type>/<id> [ask=<id>] [outcome=<outcome>]] [reason="<reason>"] <payload>`,
/// with `blob=<hash>:<size>` in place of a payload in the blob store, and
/// `hidden` ([`reveal`]), if set, in place of the payload and as the reason
/// (a plaintext rejection code is printed even then, [`is_plain_code`]).
fn journal_line(env: &Envelope, hidden: Option<&str>) -> anyhow::Result<String> {
    let cause = env.cause.as_ref().map_or_else(
        || "none".to_owned(),
        |c| format!("{}:{}", c.partition, c.offset),
    );
    let call = env
        .call_id
        .as_deref()
        .map_or_else(String::new, |id| format!(" call={id}"));
    let peer = env.peer.as_ref().map_or_else(String::new, peer_text);
    let reason = match (env.reason.as_deref(), hidden) {
        (None, _) => String::new(),
        (Some(r), Some(hidden)) if !is_plain_code(env.kind(), r) => format!(" reason={hidden}"),
        (Some(r), _) => format!(" reason={r:?}"),
    };
    Ok(format!(
        "{} {} {} cause={cause}{call}{peer}{reason} {}",
        env.seq,
        kind_name(env.kind()),
        rfc3339(env.timestamp_ms)?,
        match (&env.blob, hidden) {
            (Some(blob), _) => format!("blob={}:{}", hex(&blob.hash), blob.size),
            (None, Some(hidden)) => hidden.to_owned(),
            (None, None) => render_payload(&env.payload, &env.payload_codec),
        }
    ))
}

/// ` peer=<type>/<id> [ask=<id>] [outcome=<outcome>]`: the other agent of a
/// message or reply, never sealed. Its values come from command headers, so
/// they are escaped.
fn peer_text(peer: &Peer) -> String {
    let mut text = format!(
        " peer={}/{}",
        peer.agent_type.escape_debug(),
        peer.agent_id.escape_debug()
    );
    for (name, value) in [("ask", &peer.ask), ("outcome", &peer.outcome)] {
        if let Some(value) = value {
            text.push_str(&format!(" {name}={}", value.escape_debug()));
        }
    }
    text
}

/// The same fields as [`journal_line`], as one JSON object; `cause`, `call`,
/// `peer` (`{"type", "id", "ask", "outcome"}`) and `reason` are null if
/// absent. A payload in the blob store gives
/// `"payload": null` and `"blob": {"hash", "size", "media_type"}`; `blob` is
/// null otherwise. `hidden`, if set, is the payload and the reason, but for
/// a plaintext rejection code ([`is_plain_code`]).
fn journal_json(env: &Envelope, hidden: Option<&str>) -> anyhow::Result<Value> {
    let (payload, blob) = match &env.blob {
        Some(blob) => (
            Value::Null,
            json!({"hash": hex(&blob.hash), "size": blob.size, "media_type": blob.media_type}),
        ),
        None => (
            Value::String(hidden.map_or_else(
                || render_payload(&env.payload, &env.payload_codec),
                str::to_owned,
            )),
            Value::Null,
        ),
    };
    let reason = env.reason.as_deref().map(|r| match hidden {
        Some(hidden) if !is_plain_code(env.kind(), r) => hidden,
        _ => r,
    });
    Ok(json!({
        "seq": env.seq,
        "kind": kind_name(env.kind()),
        "time": rfc3339(env.timestamp_ms)?,
        "cause": env.cause.as_ref().map(|c| json!({"partition": c.partition, "offset": c.offset})),
        "call": env.call_id,
        "peer": env.peer.as_ref().map(|p| {
            json!({"type": p.agent_type, "id": p.agent_id, "ask": p.ask, "outcome": p.outcome})
        }),
        "reason": reason,
        "payload": payload,
        "blob": blob,
    }))
}

/// `bytes` as lowercase hex.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The name `truso journal` prints for a record kind. Part of the CLI's output
/// contract: spelled out here so a rename in `truso-core` cannot change it.
fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Unspecified => "Unspecified",
        Kind::InputReceived => "InputReceived",
        Kind::InputRejected => "InputRejected",
        Kind::Event => "Event",
        Kind::LlmIntent => "LlmIntent",
        Kind::LlmResult => "LlmResult",
        Kind::DuplicateResultIgnored => "DuplicateResultIgnored",
        Kind::OutputEmitted => "OutputEmitted",
        Kind::ResultRejected => "ResultRejected",
        Kind::LlmFailed => "LlmFailed",
        Kind::ToolIntent => "ToolIntent",
        Kind::ToolResult => "ToolResult",
        Kind::ToolFailed => "ToolFailed",
        Kind::ToolUnknown => "ToolUnknown",
        Kind::ToolRejected => "ToolRejected",
        Kind::LateResult => "LateResult",
        Kind::ToolRetry => "ToolRetry",
        Kind::Erased => "Erased",
        Kind::ConversationChanged => "ConversationChanged",
        Kind::CompactionStarted => "CompactionStarted",
        Kind::ContextViewUpdated => "ContextViewUpdated",
        Kind::TimerScheduled => "TimerScheduled",
        Kind::TimerCancelled => "TimerCancelled",
        Kind::TimerFired => "TimerFired",
        Kind::WaitOpened => "WaitOpened",
        Kind::WaitClosed => "WaitClosed",
        Kind::MessageSent => "MessageSent",
    }
}

/// A payload as text if its codec is `json` or `text` (invalid UTF-8 is replaced), else its size.
fn render_payload(payload: &[u8], codec: &str) -> String {
    match codec {
        "json" | "text" => String::from_utf8_lossy(payload).into_owned(),
        other => format!("<{} bytes, codec={other}>", payload.len()),
    }
}

/// Unix milliseconds as an RFC 3339 UTC timestamp.
fn rfc3339(unix_ms: i64) -> anyhow::Result<String> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(unix_ms) * 1_000_000)
        .map_err(|e| anyhow!("bad journal timestamp {unix_ms}: {e}"))?
        .format(&Rfc3339)
        .map_err(|e| anyhow!("cannot format timestamp {unix_ms}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use truso_crypt::ALGORITHM;

    #[test]
    fn payloads_render_by_codec() {
        assert_eq!(render_payload(b"{\"a\":1}", "json"), "{\"a\":1}");
        assert_eq!(render_payload(b"hi", "text"), "hi");
        assert_eq!(
            render_payload(&[0, 1, 2], "proto"),
            "<3 bytes, codec=proto>"
        );
    }

    #[test]
    fn kind_names_are_pinned() {
        let names = [
            (Kind::InputReceived, "InputReceived"),
            (Kind::InputRejected, "InputRejected"),
            (Kind::Event, "Event"),
            (Kind::LlmIntent, "LlmIntent"),
            (Kind::LlmResult, "LlmResult"),
            (Kind::DuplicateResultIgnored, "DuplicateResultIgnored"),
            (Kind::OutputEmitted, "OutputEmitted"),
            (Kind::ResultRejected, "ResultRejected"),
            (Kind::LlmFailed, "LlmFailed"),
            (Kind::ToolIntent, "ToolIntent"),
            (Kind::ToolResult, "ToolResult"),
            (Kind::ToolFailed, "ToolFailed"),
            (Kind::ToolUnknown, "ToolUnknown"),
            (Kind::ToolRejected, "ToolRejected"),
            (Kind::LateResult, "LateResult"),
            (Kind::ToolRetry, "ToolRetry"),
            (Kind::Erased, "Erased"),
            (Kind::ConversationChanged, "ConversationChanged"),
            (Kind::CompactionStarted, "CompactionStarted"),
            (Kind::ContextViewUpdated, "ContextViewUpdated"),
            (Kind::TimerScheduled, "TimerScheduled"),
            (Kind::TimerCancelled, "TimerCancelled"),
            (Kind::TimerFired, "TimerFired"),
            (Kind::WaitOpened, "WaitOpened"),
            (Kind::WaitClosed, "WaitClosed"),
            (Kind::MessageSent, "MessageSent"),
            (Kind::Unspecified, "Unspecified"),
        ];
        for (kind, name) in names {
            assert_eq!(kind_name(kind), name);
        }
    }

    #[test]
    fn journal_prints_the_peer() {
        let mut env = Envelope {
            seq: 2,
            kind: Kind::InputReceived as i32,
            timestamp_ms: 1_700_000_000_123,
            payload: b"1".to_vec(),
            payload_codec: "json".into(),
            peer: Some(truso_core::Peer {
                agent_type: "ledger".into(),
                agent_id: "l-1".into(),
                ask: Some("a:w1".into()),
                outcome: Some("answered".into()),
            }),
            ..Default::default()
        };
        assert_eq!(
            journal_line(&env, None).unwrap(),
            "2 InputReceived 2023-11-14T22:13:20.123Z cause=none \
             peer=ledger/l-1 ask=a:w1 outcome=answered 1"
        );
        assert_eq!(
            journal_json(&env, None).unwrap()["peer"],
            json!({"type": "ledger", "id": "l-1", "ask": "a:w1", "outcome": "answered"})
        );
        // A plain message: no ask, no outcome. The sender's names come from
        // headers, so a control character is escaped.
        let peer = env.peer.as_mut().unwrap();
        (peer.ask, peer.outcome) = (None, None);
        peer.agent_id = "l\n1".into();
        let line = journal_line(&env, None).unwrap();
        assert!(line.contains("cause=none peer=ledger/l\\n1 1"), "{line}");
        let v = journal_json(&env, None).unwrap();
        assert!(v["peer"]["ask"].is_null() && v["peer"]["outcome"].is_null());
        env.peer = None;
        assert!(!journal_line(&env, None).unwrap().contains("peer"));
        assert!(journal_json(&env, None).unwrap()["peer"].is_null());
    }

    #[test]
    fn journal_line_prints_the_reason_when_set() {
        let mut env = Envelope {
            seq: 4,
            kind: Kind::LlmFailed as i32,
            timestamp_ms: 1_700_000_000_123,
            cause: Some(truso_core::Cause {
                topic: "t".into(),
                partition: 1,
                offset: 9,
            }),
            call_id: Some("a:2".into()),
            reason: Some("permanent LLM error: bad".into()),
            payload_codec: "text".into(),
            ..Default::default()
        };
        assert_eq!(
            journal_line(&env, None).unwrap(),
            "4 LlmFailed 2023-11-14T22:13:20.123Z cause=1:9 call=a:2 \
             reason=\"permanent LLM error: bad\" "
        );
        assert_eq!(
            journal_json(&env, None).unwrap()["reason"],
            "permanent LLM error: bad"
        );
        env.reason = None;
        assert!(!journal_line(&env, None).unwrap().contains("reason"));
        assert!(journal_json(&env, None).unwrap()["reason"].is_null());
    }

    #[test]
    fn journal_line_prints_a_blob_ref_in_place_of_the_payload() {
        let blob = BlobRef::of(b"{\"a\":1}", "application/json");
        let env = Envelope {
            seq: 2,
            kind: Kind::Event as i32,
            timestamp_ms: 1_700_000_000_123,
            payload_codec: "json".into(),
            blob: Some(truso_core::envelope::BlobRef {
                hash: blob.hash.to_vec(),
                size: blob.size,
                media_type: blob.media_type.clone(),
            }),
            ..Default::default()
        };
        assert_eq!(
            journal_line(&env, None).unwrap(),
            format!(
                "2 Event 2023-11-14T22:13:20.123Z cause=none blob={}:7",
                blob.hex()
            )
        );
        let v = journal_json(&env, None).unwrap();
        assert!(v["payload"].is_null());
        assert_eq!(
            v["blob"],
            json!({"hash": blob.hex(), "size": 7, "media_type": "application/json"})
        );
    }

    #[test]
    fn owner_line_prints_a_dash_for_an_empty_address() {
        let mut owner = Owner {
            node_id: "n-1".into(),
            address: "10.0.0.1:7000".into(),
            since_ms: 0,
        };
        assert_eq!(owner_line(3, &owner), "3  n-1  10.0.0.1:7000");
        owner.address.clear();
        assert_eq!(owner_line(3, &owner), "3  n-1  -");
    }

    #[test]
    fn dead_line_prints_position_reason_key_and_size() {
        let mut rec = DeadRecord {
            partition: 2,
            offset: 7,
            key: Some(b"acct-1".to_vec()),
            payload: b"{}".to_vec(),
            headers: Vec::new(),
            reason: truso_storage::DeadReason::Misplaced,
            truncated: None,
        };
        assert_eq!(
            dead_line(&rec, None),
            r#"partition=2 offset=7 reason=misplaced key="acct-1" payload=2 bytes"#
        );
        rec.key = Some(vec![b'a', 0xff]);
        assert!(
            dead_line(&rec, None).contains("key=\"a\u{fffd}\""),
            "{}",
            dead_line(&rec, None)
        );
        rec.key = None;
        rec.reason = truso_storage::DeadReason::NoKey;
        assert_eq!(
            dead_line(&rec, None),
            "partition=2 offset=7 reason=no_key key=none payload=2 bytes"
        );
        let rec = rec.without_payload();
        assert_eq!(
            dead_line(&rec, None),
            "partition=2 offset=7 reason=no_key key=none payload=0 bytes truncated=2"
        );
    }

    #[test]
    fn timestamps_are_rfc3339_utc() {
        assert_eq!(
            rfc3339(1_700_000_000_123).unwrap(),
            "2023-11-14T22:13:20.123Z"
        );
    }

    /// A journal record of agent `a` sealed with `key` as the runtime seals
    /// one: the payload with the marker, the reason as sealed text.
    fn sealed(key: &AgentKey, payload: &[u8], reason: Option<&str>) -> Envelope {
        sealed_as(key, Kind::LlmFailed, payload, reason)
    }

    /// [`sealed`] for a record of `kind`.
    fn sealed_as(key: &AgentKey, kind: Kind, payload: &[u8], reason: Option<&str>) -> Envelope {
        let mut env = Envelope {
            agent_id: "a".into(),
            seq: 3,
            kind: kind as i32,
            payload_codec: "json".into(),
            ..Default::default()
        };
        let (agent_id, seq, kind) = ("a", env.seq, env.kind);
        env.reason = reason.map(|r| {
            let aad = Aad::Reason {
                agent_id,
                seq,
                kind,
            };
            truso_crypt::seal_text(key, &aad, r).unwrap()
        });
        let aad = Aad::Journal {
            agent_id,
            seq,
            kind,
        };
        let sealed = truso_crypt::seal(key, &aad, payload).unwrap();
        env.payload = sealed.ciphertext;
        env.encryption = Some(truso_core::Encryption {
            key_id: key.id().to_owned(),
            algorithm: ALGORITHM.to_owned(),
            nonce: sealed.nonce.to_vec(),
        });
        env
    }

    fn keys_of(key: &AgentKey) -> AgentKeys {
        AgentKeys::from([("a".to_owned(), key.clone())])
    }

    #[test]
    fn reveal_opens_a_sealed_payload_and_reason() {
        let key = AgentKey::generate().unwrap();
        let mut env = sealed(&key, b"{\"m\":1}", Some("down"));
        assert_eq!(reveal(&keys_of(&key), false, &mut env), None);
        assert!(env.encryption.is_none());
        let line = journal_line(&env, None).unwrap();
        assert!(line.ends_with(" reason=\"down\" {\"m\":1}"), "{line}");
        // An empty payload sealed with its reason.
        let mut env = sealed(&key, b"", Some("down"));
        assert_eq!(reveal(&keys_of(&key), false, &mut env), None);
        assert!(env.payload.is_empty());
        assert_eq!(env.reason.as_deref(), Some("down"));
    }

    #[test]
    fn reveal_leaves_an_unmarked_enc_reason_as_it_is() {
        let key = AgentKey::generate().unwrap();
        let mut env = Envelope {
            agent_id: "a".into(),
            seq: 1,
            kind: Kind::LlmFailed as i32,
            reason: Some("enc: not sealed".into()),
            payload_codec: "text".into(),
            ..Default::default()
        };
        for erased in [false, true] {
            assert_eq!(reveal(&keys_of(&key), erased, &mut env), None);
        }
        let line = journal_line(&env, None).unwrap();
        assert!(line.contains(" reason=\"enc: not sealed\""), "{line}");
    }

    /// A record written before rejection codes stayed plaintext: the code is
    /// sealed like any other reason.
    #[test]
    fn old_sealed_rejection_reason_still_opens() {
        let key = AgentKey::generate().unwrap();
        for kind in [Kind::InputRejected, Kind::ResultRejected] {
            for payload in [&b"{\"m\":1}"[..], b""] {
                let mut env = sealed_as(&key, kind, payload, Some("duplicate_command"));
                assert!(env.reason.as_deref().unwrap().starts_with("enc:"));
                assert_eq!(reveal(&keys_of(&key), false, &mut env), None);
                assert_eq!(env.reason.as_deref(), Some("duplicate_command"));
                assert_eq!(env.payload, payload);
                assert!(env.encryption.is_none());
            }
        }
    }

    #[test]
    fn reveal_opens_the_payload_beside_a_plaintext_rejection_code() {
        let key = AgentKey::generate().unwrap();
        let mut env = sealed_as(&key, Kind::InputRejected, b"{\"m\":1}", None);
        env.reason = Some("agent".into());
        assert_eq!(reveal(&keys_of(&key), false, &mut env), None);
        assert_eq!(env.reason.as_deref(), Some("agent"));
        assert_eq!(env.payload, b"{\"m\":1}");
        assert!(env.encryption.is_none());
    }

    #[test]
    fn a_rejection_code_prints_beside_the_placeholder() {
        let key = AgentKey::generate().unwrap();
        for (erased, hidden) in [(false, ENCRYPTED), (true, ERASED)] {
            let mut env = sealed_as(&key, Kind::InputRejected, b"detail", None);
            env.reason = Some("duplicate_command".into());
            assert_eq!(reveal(&AgentKeys::new(), erased, &mut env), Some(hidden));
            let line = journal_line(&env, Some(hidden)).unwrap();
            assert!(
                line.ends_with(&format!(" reason=\"duplicate_command\" {hidden}")),
                "{line}"
            );
            let v = journal_json(&env, Some(hidden)).unwrap();
            assert_eq!(
                (&v["payload"], &v["reason"]),
                (&json!(hidden), &json!("duplicate_command"))
            );
        }
        // A sealed one, as older journals hold, is hidden.
        let env = sealed_as(&key, Kind::InputRejected, b"detail", Some("agent"));
        let line = journal_line(&env, Some(ENCRYPTED)).unwrap();
        assert!(line.ends_with(" reason=<encrypted> <encrypted>"), "{line}");
        let v = journal_json(&env, Some(ENCRYPTED)).unwrap();
        assert_eq!(v["reason"], json!(ENCRYPTED));
    }

    #[test]
    fn reveal_hides_what_it_cannot_open() {
        let key = AgentKey::generate().unwrap();
        let other = AgentKey::generate().unwrap();
        let original = sealed(&key, b"{\"m\":1}", Some("down"));
        let mut tampered = original.clone();
        tampered.payload[0] ^= 1;
        let mut bad_reason = original.clone();
        bad_reason.reason = Some(format!("{}AAAA", original.reason.clone().unwrap()));
        let cases = [
            (AgentKeys::new(), false, original.clone(), ENCRYPTED),
            (keys_of(&other), false, original.clone(), ENCRYPTED),
            (keys_of(&key), false, tampered, ENCRYPTED),
            (keys_of(&key), false, bad_reason, ENCRYPTED),
            // Erased: whatever keys there are.
            (keys_of(&key), true, original.clone(), ERASED),
        ];
        for (keys, erased, mut env, expected) in cases {
            let before = env.clone();
            assert_eq!(reveal(&keys, erased, &mut env), Some(expected));
            assert_eq!(env, before, "the record changed");
            let line = journal_line(&env, Some(expected)).unwrap();
            assert!(
                line.ends_with(&format!(" reason={expected} {expected}")),
                "{line}"
            );
            assert!(!line.contains(&hex(&env.payload)), "{line}");
            assert!(!line.contains(env.reason.as_deref().unwrap()), "{line}");
            let v = journal_json(&env, Some(expected)).unwrap();
            assert_eq!(
                (&v["payload"], &v["reason"]),
                (&json!(expected), &json!(expected))
            );
        }
    }

    /// A dead letter of agent `a` at 1:7 with `payload`, sealed with `key`
    /// as an outcome of call `a:2` or, if `as_dead`, as a dead letter.
    fn dead_sealed(key: &AgentKey, payload: &[u8], as_dead: bool) -> DeadRecord {
        let mut rec = DeadRecord {
            partition: 1,
            offset: 7,
            key: Some(b"a".to_vec()),
            payload: Vec::new(),
            headers: vec![(headers::CALL_ID.into(), b"a:2".to_vec())],
            reason: truso_storage::DeadReason::AgentPanic,
            truncated: None,
        };
        let (aad, name) = if as_dead {
            let aad = Aad::Dead {
                agent_id: "a",
                partition: 1,
                offset: 7,
            };
            (aad, headers::DEAD_ENC)
        } else {
            let aad = Aad::Outcome {
                agent_id: "a",
                call_id: "a:2",
            };
            (aad, headers::ENC)
        };
        let sealed = truso_crypt::seal(key, &aad, payload).unwrap();
        let header = EncHeader {
            key_id: key.id().to_owned(),
            nonce: sealed.nonce,
        };
        rec.payload = sealed.ciphertext;
        rec.headers
            .push((name.to_owned(), header.to_value().into_bytes()));
        rec
    }

    #[test]
    fn dead_payloads_open_by_their_marker() {
        let key = AgentKey::generate().unwrap();
        let other = AgentKey::generate().unwrap();
        for as_dead in [false, true] {
            let rec = dead_sealed(&key, b"{\"m\":1}", as_dead);
            let seal = sealed_dead(&rec).expect("a marker");
            assert_eq!(
                open_dead_payload(&key, "a", &rec, &seal).as_deref(),
                Some(&b"{\"m\":1}"[..])
            );
            assert_eq!(open_dead_payload(&other, "a", &rec, &seal), None);
            assert_eq!(open_dead_payload(&key, "b", &rec, &seal), None);
        }
        // No marker, or no payload: not sealed.
        let mut rec = dead_sealed(&key, b"{}", true);
        rec.headers.retain(|(k, _)| k != headers::DEAD_ENC);
        assert!(sealed_dead(&rec).is_none());
        let rec = dead_sealed(&key, b"{}", true).without_payload();
        assert!(sealed_dead(&rec).is_none());
        // A marker that does not parse.
        let mut rec = dead_sealed(&key, b"{}", false);
        rec.headers
            .push((headers::ENC.into(), b"enc:nonsense".to_vec()));
        let seal = sealed_dead(&rec).unwrap();
        assert!(matches!(seal, DeadSeal::Unreadable));
        assert_eq!(open_dead_payload(&key, "a", &rec, &seal), None);
    }

    #[test]
    fn dead_line_appends_what_is_shown_of_a_sealed_payload() {
        let key = AgentKey::generate().unwrap();
        let rec = dead_sealed(&key, b"{}", true);
        let line = dead_line(&rec, Some(ERASED));
        assert!(line.ends_with(" payload=18 bytes <erased>"), "{line}");
        assert!(!line.contains(&hex(&rec.payload)), "{line}");
    }
}
