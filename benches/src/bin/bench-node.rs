//! Runs the bench agent on a Truso node, against the stub, until Ctrl-C or SIGTERM.
//!
//! Reads the storage from `TRUSO_STORAGE` (`kafka`, the default, reached
//! through `TRUSO_KAFKA_BOOTSTRAP`; or `postgres`, through
//! `TRUSO_POSTGRES_URL`; see `truso-backends`), the partition count from
//! `TRUSO_PARTITIONS` (required), the stub's base URL from `BENCH_STUB_URL`
//! (required: the LLM is `<url>/v1`, the tool `<url>/tool/charge`) and an
//! optional agent type name from `TRUSO_AGENT_NAME`. `TRUSO_STORE` (`memory`,
//! `redb`, or `rocksdb` if built with that feature) and `TRUSO_STATE_DIR`
//! choose the local state store; without `TRUSO_STORE` the library default
//! applies: redb with a state directory, memory without.
//!
//! It logs one JSON object per line, for the harness to read
//! ([`truso_bench::procs::Stack::recovered_lines`]).

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use tracing_subscriber::EnvFilter;
use truso_bench::agent::{BenchAgent, TOOL, charge_tool};
use truso_bench::procs;
use truso_effects::OpenAiProvider;
use truso_runtime::{AgentOptions, Node, StoreKind};

/// Runs the bench agent against the stub until Ctrl-C or SIGTERM.
#[derive(Parser)]
struct Args {
    /// Partition count of the agent type's topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Base URL of the stub.
    #[arg(long, env = "BENCH_STUB_URL")]
    stub_url: String,
    /// Agent type name used in topic names; defaults to `bench`.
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
    /// Most effects (LLM and tool calls) the node runs at once; 0 is no limit
    /// [default: the runtime's].
    #[arg(long, value_name = "N")]
    max_concurrent_effects: Option<usize>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    procs::exit_with_parent();
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    if let Some(store) = args.store
        && store != StoreKind::Memory
        && args.state_dir.is_none()
    {
        anyhow::bail!("TRUSO_STATE_DIR is required for the {store:?} store");
    }
    let mut opts = AgentOptions::new(args.partitions).tools([TOOL]);
    if let Some(name) = args.name {
        opts = opts.name(name);
    }
    // The provider first: it refuses a URL with credentials without quoting them.
    let stub = args.stub_url.trim_end_matches('/');
    let llm = OpenAiProvider::new(format!("{stub}/v1"), None)?;
    let mut builder = Node::builder()
        .storage(truso_backends::from_env().await?)
        .llm(Arc::new(llm))
        .tool(Arc::new(charge_tool(stub)?))
        .max_concurrent_effects(procs::effect_limit(args.max_concurrent_effects))
        .register::<BenchAgent>(opts);
    if let Some(store) = args.store {
        builder = builder.store(store);
    }
    if let Some(dir) = args.state_dir {
        builder = builder.state_dir(dir);
    }
    let node = builder.build()?;
    node.run(truso_runtime::stop_signal())
        .await
        .context("node failed")?;
    Ok(())
}
