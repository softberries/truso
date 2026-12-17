//! `truso`: a developer CLI for poking at a running Truso node.
//!
//! - `truso send <type> <agent-id> <json>` sends a command to an agent.
//! - `truso outputs <type>` follows the committed outputs of an agent type.
//! - `truso journal <type> <agent-id>` prints one agent's journal. A record
//!   whose payload is in the blob store prints `blob=<hash>:<size>` in place
//!   of it; with `--blob-dir <path>` the payload is read from the local blob
//!   store in that directory and printed instead.
//! - `truso dead <type>` prints the records the node dead-lettered.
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

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use truso_blob::{BlobRef, BlobStore, ObjectBlobStore};
use truso_core::{Envelope, Kind};
use truso_storage::{
    DeadRecord, OutputMessage, Owner, Storage, StorageError, headers, partition_for,
};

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
    /// Print which node owns each partition of an agent type, as the nodes
    /// published it: one `partition  node_id  address` line per partition,
    /// sorted by partition. A hint: a dead node stays listed until its
    /// partition is taken over.
    Owners {
        /// Agent type.
        r#type: String,
    },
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

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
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
        Command::Owners { r#type } => owners(s, &r#type).await,
    }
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
    let mut out = io::stdout().lock();
    for env in &records {
        if as_json {
            writeln!(out, "{}", journal_json(env)?)?;
        } else {
            writeln!(out, "{}", journal_line(env)?)?;
        }
    }
    Ok(())
}

async fn dead(storage: &dyn Storage, name: &str) -> anyhow::Result<()> {
    let records = storage
        .reader()
        .read_dead(name)
        .await
        .with_context(|| format!("agent type {name}"))?;
    let mut out = io::stdout().lock();
    for rec in &records {
        writeln!(out, "{}", dead_line(rec))?;
    }
    Ok(())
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
/// payload; the key as UTF-8 with invalid bytes replaced, Debug-quoted.
fn dead_line(rec: &DeadRecord) -> String {
    let key = rec.key.as_deref().map_or_else(
        || "none".to_owned(),
        |k| format!("{:?}", String::from_utf8_lossy(k)),
    );
    let truncated = rec
        .truncated
        .map_or_else(String::new, |n| format!(" truncated={n}"));
    format!(
        "partition={} offset={} reason={} key={key} payload={} bytes{truncated}",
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

/// `<seq> <Kind> <time> cause=<partition>:<offset> [call=<id>] [reason="<reason>"] <payload>`,
/// with `blob=<hash>:<size>` in place of a payload in the blob store.
fn journal_line(env: &Envelope) -> anyhow::Result<String> {
    let cause = env.cause.as_ref().map_or_else(
        || "none".to_owned(),
        |c| format!("{}:{}", c.partition, c.offset),
    );
    let call = env
        .call_id
        .as_deref()
        .map_or_else(String::new, |id| format!(" call={id}"));
    let reason = env
        .reason
        .as_deref()
        .map_or_else(String::new, |r| format!(" reason={r:?}"));
    Ok(format!(
        "{} {} {} cause={cause}{call}{reason} {}",
        env.seq,
        kind_name(env.kind()),
        rfc3339(env.timestamp_ms)?,
        match &env.blob {
            Some(blob) => format!("blob={}:{}", hex(&blob.hash), blob.size),
            None => render_payload(&env.payload, &env.payload_codec),
        }
    ))
}

/// The same fields as [`journal_line`], as one JSON object; `cause`, `call`
/// and `reason` are null if absent. A payload in the blob store gives
/// `"payload": null` and `"blob": {"hash", "size", "media_type"}`; `blob` is
/// null otherwise.
fn journal_json(env: &Envelope) -> anyhow::Result<Value> {
    let (payload, blob) = match &env.blob {
        Some(blob) => (
            Value::Null,
            json!({"hash": hex(&blob.hash), "size": blob.size, "media_type": blob.media_type}),
        ),
        None => (
            Value::String(render_payload(&env.payload, &env.payload_codec)),
            Value::Null,
        ),
    };
    Ok(json!({
        "seq": env.seq,
        "kind": kind_name(env.kind()),
        "time": rfc3339(env.timestamp_ms)?,
        "cause": env.cause.as_ref().map(|c| json!({"partition": c.partition, "offset": c.offset})),
        "call": env.call_id,
        "reason": env.reason,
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
            (Kind::Unspecified, "Unspecified"),
        ];
        for (kind, name) in names {
            assert_eq!(kind_name(kind), name);
        }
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
            journal_line(&env).unwrap(),
            "4 LlmFailed 2023-11-14T22:13:20.123Z cause=1:9 call=a:2 \
             reason=\"permanent LLM error: bad\" "
        );
        assert_eq!(
            journal_json(&env).unwrap()["reason"],
            "permanent LLM error: bad"
        );
        env.reason = None;
        assert!(!journal_line(&env).unwrap().contains("reason"));
        assert!(journal_json(&env).unwrap()["reason"].is_null());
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
            journal_line(&env).unwrap(),
            format!(
                "2 Event 2023-11-14T22:13:20.123Z cause=none blob={}:7",
                blob.hex()
            )
        );
        let v = journal_json(&env).unwrap();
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
            dead_line(&rec),
            r#"partition=2 offset=7 reason=misplaced key="acct-1" payload=2 bytes"#
        );
        rec.key = Some(vec![b'a', 0xff]);
        assert!(
            dead_line(&rec).contains("key=\"a\u{fffd}\""),
            "{}",
            dead_line(&rec)
        );
        rec.key = None;
        rec.reason = truso_storage::DeadReason::NoKey;
        assert_eq!(
            dead_line(&rec),
            "partition=2 offset=7 reason=no_key key=none payload=2 bytes"
        );
        let rec = rec.without_payload();
        assert_eq!(
            dead_line(&rec),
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
}
