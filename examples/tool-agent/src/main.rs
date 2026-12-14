//! Runs the tool agent on a Truso node, with its three HTTP tools, until Ctrl-C.
//!
//! Reads the storage from `TRUSO_STORAGE` (`kafka`, the default, reached
//! through `TRUSO_KAFKA_BOOTSTRAP`; or `postgres`, through
//! `TRUSO_POSTGRES_URL`; see `truso-backends`), the partition count from
//! `TRUSO_PARTITIONS` (required), the tools' base URL from `TRUSO_TOOL_URL`
//! (required: the tools `idem`, `amo` and `query` post to `<url>/<name>`,
//! `query` asks its status at `<url>/query/status`), their timeout from
//! `TRUSO_TOOL_TIMEOUT_MS` (default 30 000) and an optional agent type name
//! from `TRUSO_AGENT_NAME`. `TRUSO_STORE` (`memory`, `redb`, or `rocksdb` if
//! built with that feature) and `TRUSO_STATE_DIR` choose the local state
//! store; without `TRUSO_STORE` the library default applies: redb with a
//! state directory, memory without.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use tool_agent::{TOOLS, ToolAgent, http_tools};
use tracing_subscriber::EnvFilter;
use truso_runtime::{AgentOptions, Node, StoreKind};

/// Runs the tool agent with its three HTTP tools until Ctrl-C.
#[derive(Parser)]
struct Args {
    /// Partition count of the agent type's topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Base URL of the tools.
    #[arg(long, env = "TRUSO_TOOL_URL")]
    tool_url: String,
    /// Timeout of every tool call, in milliseconds.
    #[arg(long, env = "TRUSO_TOOL_TIMEOUT_MS", default_value_t = 30_000)]
    tool_timeout_ms: u64,
    /// Agent type name used in topic names; defaults to `tool-agent`.
    #[arg(long, env = "TRUSO_AGENT_NAME")]
    name: Option<String>,
    /// Local state store: `memory`, `redb`, or `rocksdb` if built with that
    /// feature; the library default if unset (redb with a state directory,
    /// else memory).
    #[arg(long, env = "TRUSO_STORE")]
    store: Option<StoreKind>,
    /// Directory of the local state stores; required unless the store is `memory`.
    #[arg(long, env = "TRUSO_STATE_DIR")]
    state_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    if let Some(store) = args.store
        && store != StoreKind::Memory
        && args.state_dir.is_none()
    {
        anyhow::bail!("TRUSO_STATE_DIR is required for the {store:?} store");
    }
    let mut opts = AgentOptions::new(args.partitions).tools(TOOLS.map(|(name, _)| name));
    if let Some(name) = args.name {
        opts = opts.name(name);
    }
    let mut builder = Node::builder().storage(truso_backends::from_env().await?);
    for tool in http_tools(&args.tool_url, Duration::from_millis(args.tool_timeout_ms))? {
        builder = builder.tool(Arc::new(tool));
    }
    builder = builder.register::<ToolAgent>(opts);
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

/// Resolves on Ctrl-C. If the signal handler cannot be installed, reports it
/// and resolves at once, so the node stops instead of running unstoppable.
async fn ctrl_c() {
    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("cannot listen for Ctrl-C: {e}");
    }
}
