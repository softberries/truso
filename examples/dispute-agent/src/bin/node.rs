//! A node of the demo: runs the `dispute` and `merchant` agents, both
//! encrypted, until Ctrl-C or SIGTERM. Built with the feature `v2`, the
//! dispute agent is at schema version 2.
//!
//! Settings come from the environment (or the options of the same name):
//!
//! | Variable | Default | |
//! |---|---|---|
//! | `TRUSO_STORAGE` | `kafka` | `kafka` or `postgres` |
//! | `TRUSO_KAFKA_BOOTSTRAP`, `TRUSO_POSTGRES_URL` | required by its backend | |
//! | `TRUSO_PARTITIONS` | required | partitions of both agent types |
//! | `TRUSO_STATE_DIR` | none | local state stores; without one nothing is passivated |
//! | `TRUSO_STORE` | by the state directory | `memory` or `redb` |
//! | `TRUSO_NODE_ID` | `<hostname>-<pid>` | |
//! | `TRUSO_LLM` | `scripted` | `scripted`, `anthropic` or `openai` |
//! | `TRUSO_MODEL` | `claude-opus-5-5` | required for `openai`, unused by `scripted` |
//! | `DEMO_LLM_TIMEOUT_S` | `60` | an LLM call without an answer by then, retries included, has failed |
//! | `WORLD_URL` | required | the tools, and the scripted LLM |
//! | `DEMO_MERCHANT_DEADLINE_S` | `604800` | how long a merchant has to reply |
//! | `DEMO_DIGEST_EVERY_S` | `86400` | time between a merchant's digests |
//! | `DEMO_IDLE_AFTER_S` | `300` | an agent idle this long leaves memory |
//! | `DEMO_SNAPSHOT_EVERY` | `100` | records between an agent's snapshots |
//! | `DEMO_MAX_TURNS` | `200` | turns a conversation call sends before compaction |
//! | `DEMO_BLOB_DIR` | required | blob store, shared by all nodes |
//! | `DEMO_METRICS_LISTEN` | `127.0.0.1:9464` | serves `GET /metrics` |
//!
//! `anthropic` reads its key from `ANTHROPIC_API_KEY`; `openai` sends to
//! `OPENAI_BASE_URL` with the key in `OPENAI_API_KEY` if set. Keys are read
//! from the environment only, and never printed. `TRUSO_LIVENESS_TIMEOUT_MS`
//! is read by the storage backend.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::routing::get;
use clap::{Parser, ValueEnum};
use dispute_agent::{
    AppConfig, Bounded, Dispute, FRAUD, Merchant, ORDER, SHIPMENT, SUBMIT, configure, tools,
};
use metrics_exporter_prometheus::PrometheusBuilder;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use truso_blob::ObjectBlobStore;
use truso_core::{ConversationPolicy, DEFAULT_KEEP_RECENT, RollingSummariser};
use truso_effects::{AnthropicProvider, LlmProvider, OpenAiProvider};
use truso_runtime::{AgentOptions, Node, Passivation, SnapshotPolicy, StoreKind};
use url::Url;

/// How often the metrics recorder drains what it holds.
const UPKEEP: Duration = Duration::from_secs(5);

/// Most tokens of a summary.
const SUMMARY_TOKENS: u32 = 4096;

/// Where the LLM calls go.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Llm {
    /// The script `world` answers with.
    Scripted,
    /// The Anthropic Messages API.
    Anthropic,
    /// An OpenAI-compatible chat completions server.
    Openai,
}

/// Runs the dispute and merchant agents until Ctrl-C or SIGTERM.
#[derive(Parser)]
struct Args {
    #[arg(long, env = "TRUSO_LLM", value_enum, default_value_t = Llm::Scripted)]
    llm: Llm,
    #[arg(long, env = "TRUSO_MODEL")]
    model: Option<String>,
    #[arg(long, env = "OPENAI_BASE_URL", hide_env_values = true)]
    openai_base_url: Option<String>,
    #[arg(long, env = "DEMO_LLM_TIMEOUT_S", default_value_t = 60,
          value_parser = clap::value_parser!(u64).range(1..))]
    llm_timeout_s: u64,
    #[arg(long, env = "WORLD_URL", hide_env_values = true)]
    world_url: Url,
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    #[arg(long, env = "TRUSO_NODE_ID")]
    node_id: Option<String>,
    #[arg(long, env = "TRUSO_STORE")]
    store: Option<StoreKind>,
    #[arg(long, env = "TRUSO_STATE_DIR")]
    state_dir: Option<PathBuf>,
    #[arg(long, env = "DEMO_MERCHANT_DEADLINE_S", default_value_t = 604_800)]
    merchant_deadline_s: u64,
    #[arg(long, env = "DEMO_DIGEST_EVERY_S", default_value_t = 86_400,
          value_parser = clap::value_parser!(u64).range(1..))]
    digest_every_s: u64,
    #[arg(long, env = "DEMO_IDLE_AFTER_S", default_value_t = 300)]
    idle_after_s: u64,
    #[arg(long, env = "DEMO_SNAPSHOT_EVERY", default_value_t = 100)]
    snapshot_every: u32,
    #[arg(long, env = "DEMO_MAX_TURNS", default_value_t = 200)]
    max_turns: usize,
    #[arg(long, env = "DEMO_BLOB_DIR")]
    blob_dir: PathBuf,
    #[arg(long, env = "DEMO_METRICS_LISTEN", default_value = "127.0.0.1:9464")]
    metrics_listen: SocketAddr,
}

/// The provider and model `args` choose. Keys come from the environment.
fn provider(args: &Args) -> anyhow::Result<(Arc<dyn LlmProvider>, String)> {
    // A variable passed through unset arrives empty.
    let model = args.model.clone().filter(|model| !model.is_empty());
    Ok(match args.llm {
        Llm::Scripted => {
            let url = format!("{}/v1", args.world_url.as_str().trim_end_matches('/'));
            let provider = OpenAiProvider::new(url, None).context("scripted provider")?;
            (Arc::new(provider), "scripted".to_owned())
        }
        Llm::Anthropic => {
            let provider = AnthropicProvider::from_env().context("Anthropic provider")?;
            let model = model.unwrap_or_else(|| AppConfig::default().model);
            (Arc::new(provider), model)
        }
        Llm::Openai => {
            let model = model.context("TRUSO_MODEL is required for the OpenAI provider")?;
            let url = args
                .openai_base_url
                .clone()
                .filter(|url| !url.is_empty())
                .context("OPENAI_BASE_URL is required for the OpenAI provider")?;
            let key = std::env::var("OPENAI_API_KEY")
                .ok()
                .filter(|key| !key.is_empty());
            let provider = OpenAiProvider::new(url, key).context("OpenAI provider")?;
            (Arc::new(provider), model)
        }
    })
}

/// Installs the recorder of the runtime's metrics and serves them as
/// Prometheus text at `GET /metrics` on `listen`.
async fn serve_metrics(listen: SocketAddr) -> anyhow::Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("cannot serve metrics on {listen}"))?;
    let address = listener.local_addr()?;
    let handle = PrometheusBuilder::new()
        .install_recorder()
        .context("metrics recorder")?;
    let upkeep = handle.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(UPKEEP).await;
            upkeep.run_upkeep();
        }
    });
    let router = Router::new().route("/metrics", get(move || async move { handle.render() }));
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::error!(%error, "the metrics are no longer served");
        }
    });
    tracing::info!(%address, "metrics are served");
    Ok(())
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
    let (llm, model) = provider(&args)?;
    let config = AppConfig {
        merchant_deadline: Duration::from_secs(args.merchant_deadline_s),
        digest_every: Duration::from_secs(args.digest_every_s),
        model: model.clone(),
        ..AppConfig::default()
    };
    anyhow::ensure!(configure(config), "the app is already configured");
    let policy = ConversationPolicy {
        max_input_tokens: Some(100_000),
        max_turns: Some(args.max_turns),
        keep_recent: (args.max_turns / 2).clamp(1, DEFAULT_KEEP_RECENT),
        summariser: Arc::new(RollingSummariser {
            model: model.clone(),
            max_tokens: SUMMARY_TOKENS,
        }),
        others: Vec::new(),
    };
    serve_metrics(args.metrics_listen).await?;

    let options = || {
        AgentOptions::new(args.partitions)
            .encrypted(true)
            .passivation(Passivation {
                idle_after: Some(Duration::from_secs(args.idle_after_s)),
                ..Passivation::default()
            })
            .snapshots(Some(SnapshotPolicy {
                every: args.snapshot_every,
                ..SnapshotPolicy::default()
            }))
    };
    let blobs = ObjectBlobStore::local(&args.blob_dir).context("DEMO_BLOB_DIR")?;
    let mut builder = Node::builder()
        .storage(truso_backends::from_env().await?)
        .blob_store(Arc::new(blobs))
        .llm(Arc::new(Bounded::new(
            llm,
            Duration::from_secs(args.llm_timeout_s),
        )));
    for tool in tools(&args.world_url).context("WORLD_URL")? {
        builder = builder.tool(Arc::new(tool));
    }
    builder = builder
        .register::<Dispute>(
            options()
                .tools([ORDER, SHIPMENT, FRAUD, SUBMIT])
                .conversation(policy),
        )
        .register::<Merchant>(options());
    if let Some(id) = &args.node_id {
        builder = builder.node_id(id);
    }
    if let Some(store) = args.store {
        builder = builder.store(store);
    }
    if let Some(dir) = &args.state_dir {
        builder = builder.state_dir(dir);
    }
    tracing::info!(
        llm = ?args.llm,
        model,
        state_version = <Dispute as truso_core::Agent>::SCHEMA_VERSION,
        "node starting"
    );
    builder
        .build()?
        .run(truso_runtime::stop_signal())
        .await
        .context("node failed")
}
