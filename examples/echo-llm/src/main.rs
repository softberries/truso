//! Runs the echo-LLM agent on a Truso node, with a fake LLM, until Ctrl-C.
//!
//! Reads the storage from `TRUSO_STORAGE` (`kafka`, the default, reached
//! through `TRUSO_KAFKA_BOOTSTRAP`; or `postgres`, through
//! `TRUSO_POSTGRES_URL`; see `truso-backends`), the partition count from
//! `TRUSO_PARTITIONS` (required) and an optional agent type name from
//! `TRUSO_AGENT_NAME`. `TRUSO_STORE` (`memory`, `redb`, or `rocksdb` if built
//! with that feature) and `TRUSO_STATE_DIR` choose the local state store;
//! without `TRUSO_STORE` the library default applies: redb with a state
//! directory, memory without.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use echo_llm::EchoLlm;
use tracing_subscriber::EnvFilter;
use truso_effects::FakeLlm;
use truso_runtime::{AgentOptions, Node, StoreKind};

/// Runs the echo-LLM agent with a fake LLM until Ctrl-C.
#[derive(Parser)]
struct Args {
    /// Partition count of the agent type's topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Agent type name used in topic names; defaults to `echo-llm`.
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
    let mut opts = AgentOptions::new(args.partitions);
    if let Some(name) = args.name {
        opts = opts.name(name);
    }
    let mut builder = Node::builder()
        .storage(truso_backends::from_env().await?)
        .llm(Arc::new(FakeLlm::new()))
        .register::<EchoLlm>(opts);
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
