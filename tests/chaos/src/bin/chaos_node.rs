//! A Truso node for the chaos tests: runs the counter and echo-LLM agents,
//! with a fake LLM and the runtime's fail points compiled in, and the tool
//! agent with three HTTP tools if given a tool URL, until Ctrl-C.
//!
//! `TRUSO_STORAGE` chooses the storage backend: `kafka`, the default and
//! only value (another value exits with a message), reached at
//! `TRUSO_KAFKA_BOOTSTRAP`. Reads the partition count from `TRUSO_PARTITIONS`
//! (required) and the agent type names from `TRUSO_COUNTER_NAME` and
//! `TRUSO_ECHO_LLM_NAME` (default `counter` and `echo-llm`).
//! `TRUSO_FAILPOINT=<name>:<n>` aborts the process on the n-th hit of fail
//! point `<name>`; `<name>:<n>:hold` blocks there instead until the file
//! named by `TRUSO_FAILPOINT_RELEASE` exists.
//!
//! `TRUSO_STORE` (`memory`, `redb`, or `rocksdb` if built with that feature)
//! and `TRUSO_STATE_DIR` choose the local state store; each node needs a
//! directory of its own. Without `TRUSO_STORE` the library default applies:
//! redb with a state directory, memory without. `TRUSO_BATCH=<max_commands>:<max_wait_ms>`
//! sets the batching of both agent types (default `64:5`; `1:0` turns it off).
//!
//! `TRUSO_SESSION_TIMEOUT_MS` sets, on Kafka, the consumer group session
//! timeout. A node killed with SIGKILL stays a group member until its
//! session expires (librdkafka's default is 45 s), and no other node gets
//! its partitions before that; the chaos tests shorten it so that each
//! restart is quick.
//! librdkafka applies it to every client and warns that producers ignore it.
//!
//! `TRUSO_TOOL_URL` (a base URL) also registers the HTTP tools `idem`
//! (idempotent), `amo` (at most once) and `query` (queryable), which post to
//! `<url>/<name>` (`query` asks its status at `<url>/query/status`), each
//! with the timeout `TRUSO_TOOL_TIMEOUT_MS` (default 2 000), and the tool
//! agent, allowed all three, under the name `TRUSO_TOOL_AGENT_NAME` (default
//! `tool-agent`).
//!
//! `TRUSO_TRANSACTION_TIMEOUT_MS` sets, on Kafka, the producers' transaction
//! timeout (librdkafka's default is 60 s): how long the broker lets a transaction stay
//! open before it aborts it, which by itself fences a stalled writer.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use counter::Counter;
use echo_llm::EchoLlm;
use tool_agent::{TOOLS, ToolAgent, http_tools};
use tracing_subscriber::EnvFilter;
use truso_effects::FakeLlm;
use truso_kafka::{KafkaConfig, KafkaStorage};
use truso_runtime::{AgentOptions, BatchOptions, Node, StoreKind};
use truso_storage::Storage;

/// The only accepted value of `TRUSO_STORAGE`, and its default.
const KAFKA: &str = "kafka";

/// Runs the counter and echo-LLM agents until Ctrl-C.
#[derive(Parser)]
struct Args {
    /// Storage backend: `kafka` (the default and only value).
    #[arg(long, env = "TRUSO_STORAGE", default_value = KAFKA)]
    storage: String,
    /// Partition count of both agent types' topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Agent type name of the counter agent.
    #[arg(long, env = "TRUSO_COUNTER_NAME", default_value = "counter")]
    counter_name: String,
    /// Agent type name of the echo-LLM agent.
    #[arg(long, env = "TRUSO_ECHO_LLM_NAME", default_value = "echo-llm")]
    echo_llm_name: String,
    /// Kafka: consumer group session timeout in milliseconds; librdkafka's
    /// default if unset.
    #[arg(long, env = "TRUSO_SESSION_TIMEOUT_MS")]
    session_timeout_ms: Option<u32>,
    /// Kafka: transaction timeout in milliseconds; librdkafka's default if unset.
    #[arg(long, env = "TRUSO_TRANSACTION_TIMEOUT_MS")]
    transaction_timeout_ms: Option<u32>,
    /// Local state store: `memory`, `redb`, or `rocksdb` if built with that
    /// feature; the library default if unset (redb with a state directory,
    /// else memory).
    #[arg(long, env = "TRUSO_STORE")]
    store: Option<StoreKind>,
    /// Directory of the local state stores; required unless the store is `memory`.
    #[arg(long, env = "TRUSO_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Commands per transaction, `<max_commands>:<max_wait_ms>`; the
    /// library default `64:5` if unset, `1:0` for one command per transaction.
    #[arg(long, env = "TRUSO_BATCH")]
    batch: Option<BatchOptions>,
    /// Base URL of the HTTP tools; without one, no tool and no tool agent.
    #[arg(long, env = "TRUSO_TOOL_URL")]
    tool_url: Option<String>,
    /// Timeout of every tool call, in milliseconds.
    #[arg(long, env = "TRUSO_TOOL_TIMEOUT_MS", default_value_t = 2_000)]
    tool_timeout_ms: u64,
    /// Agent type name of the tool agent.
    #[arg(long, env = "TRUSO_TOOL_AGENT_NAME", default_value = "tool-agent")]
    tool_agent_name: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        // Logs go to files that tests read: no colour codes between fields.
        .with_ansi(false)
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    if let Some(store) = args.store
        && store != StoreKind::Memory
        && args.state_dir.is_none()
    {
        anyhow::bail!("TRUSO_STATE_DIR is required for the {store:?} store");
    }
    let storage = storage(&args)?;
    let batch = args.batch.unwrap_or_default();
    let mut builder = Node::builder()
        .storage(storage)
        .llm(Arc::new(FakeLlm::new()))
        .register::<Counter>(
            AgentOptions::new(args.partitions)
                .name(args.counter_name)
                .batch(batch),
        )
        .register::<EchoLlm>(
            AgentOptions::new(args.partitions)
                .name(args.echo_llm_name)
                .batch(batch),
        );
    if let Some(url) = &args.tool_url {
        for tool in http_tools(url, Duration::from_millis(args.tool_timeout_ms))? {
            builder = builder.tool(Arc::new(tool));
        }
        builder = builder.register::<ToolAgent>(
            AgentOptions::new(args.partitions)
                .name(args.tool_agent_name)
                .batch(batch)
                .tools(TOOLS.map(|(name, _)| name)),
        );
    }
    if let Some(store) = args.store {
        builder = builder.store(store);
    }
    if let Some(dir) = args.state_dir {
        builder = builder.state_dir(dir);
    }
    let node = builder.build()?;
    node.run(ctrl_c()).await.context("node failed")?;
    Ok(())
}

/// The storage `TRUSO_STORAGE` selects, with the timeouts `args` set.
fn storage(args: &Args) -> anyhow::Result<Arc<dyn Storage>> {
    if args.storage != KAFKA {
        anyhow::bail!(
            "unknown storage `{}` (TRUSO_STORAGE): expected `{KAFKA}`",
            args.storage
        );
    }
    let mut kafka = KafkaConfig::from_env()?;
    if let Some(ms) = args.session_timeout_ms {
        // Heartbeats well inside the session, as librdkafka recommends (at most a third).
        let heartbeat = (ms / 6).max(100);
        kafka.overrides.extend([
            ("session.timeout.ms".to_owned(), ms.to_string()),
            ("heartbeat.interval.ms".to_owned(), heartbeat.to_string()),
        ]);
    }
    if let Some(ms) = args.transaction_timeout_ms {
        kafka
            .overrides
            .push(("transaction.timeout.ms".to_owned(), ms.to_string()));
    }
    Ok(Arc::new(KafkaStorage::new(kafka)))
}

/// Resolves on Ctrl-C. If the signal handler cannot be installed, reports it
/// and resolves at once, so the node stops instead of running unstoppable.
async fn ctrl_c() {
    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("cannot listen for Ctrl-C: {e}");
    }
}
