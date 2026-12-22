//! Runs the chat agent on a Truso node, with one LLM provider and the
//! `lookup` HTTP tool, until Ctrl-C or SIGTERM. The manual smoke test of
//! the tool-use loop against a real provider; not run in CI.
//!
//! `TRUSO_LLM` chooses the provider: `anthropic` (the default) reads its key
//! from `ANTHROPIC_API_KEY`; `openai` sends requests to `OPENAI_BASE_URL`
//! (required, such as `https://api.openai.com/v1`) with the key in
//! `OPENAI_API_KEY` if set. Keys are read from the environment only, and
//! never printed or logged. `TRUSO_MODEL` names the model (default
//! `claude-opus-5-5` for Anthropic; required for OpenAI). `TRUSO_TOOL_URL`
//! (required) is the URL the `lookup` tool posts to.
//!
//! Storage and the local state store are chosen as for the other examples:
//! `TRUSO_STORAGE` (`kafka`, the default, through `TRUSO_KAFKA_BOOTSTRAP`;
//! or `postgres`, through `TRUSO_POSTGRES_URL`), `TRUSO_PARTITIONS`
//! (required), `TRUSO_AGENT_NAME`, `TRUSO_STORE` and `TRUSO_STATE_DIR`.
//! `--encrypted` encrypts the agent type's journal, results and dead
//! letters under per-agent keys.
//!
//! The runtime keeps the conversation and compacts it with a rolling
//! summary, written by the turn's model: when a conversation call read at
//! least `TRUSO_MAX_INPUT_TOKENS` input tokens (default 100000), or would
//! send more than `TRUSO_MAX_TURNS` turns (default 200), the older turns
//! are summarised and the latest `TRUSO_KEEP_RECENT` (default 8, at least
//! 1) are kept verbatim.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use chat_agent::{ChatAgent, DEFAULT_MODEL, LOOKUP, MAX_TOKENS, http_tool, set_model};
use clap::{Parser, ValueEnum};
use tracing_subscriber::EnvFilter;
use truso_core::{ConversationPolicy, DEFAULT_KEEP_RECENT, RollingSummariser};
use truso_effects::{AnthropicProvider, LlmProvider, OpenAiProvider};
use truso_runtime::{AgentOptions, Node, StoreKind};

/// Environment variable holding the OpenAI-compatible server's key.
const OPENAI_KEY_VAR: &str = "OPENAI_API_KEY";

/// Which LLM provider the node calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Llm {
    /// The Anthropic Messages API.
    Anthropic,
    /// An OpenAI-compatible chat completions server.
    Openai,
}

/// Runs the chat agent with one LLM provider and the `lookup` HTTP tool
/// until Ctrl-C or SIGTERM.
#[derive(Parser)]
struct Args {
    /// The LLM provider.
    #[arg(long, env = "TRUSO_LLM", value_enum, default_value_t = Llm::Anthropic)]
    llm: Llm,
    /// The model; defaults to `claude-opus-5-5` for Anthropic, required for OpenAI.
    #[arg(long, env = "TRUSO_MODEL")]
    model: Option<String>,
    /// Base URL of the OpenAI-compatible server; required for OpenAI.
    #[arg(long, env = "OPENAI_BASE_URL")]
    openai_base_url: Option<String>,
    /// URL the `lookup` tool posts to.
    #[arg(long, env = "TRUSO_TOOL_URL")]
    tool_url: String,
    /// Partition count of the agent type's topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Agent type name used in topic names; defaults to `chat-agent`.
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
    /// Encrypt the agent type's journal, results and dead letters under
    /// per-agent keys.
    #[arg(long)]
    encrypted: bool,
    /// Compact the conversation when a call read at least this many input
    /// tokens.
    #[arg(long, env = "TRUSO_MAX_INPUT_TOKENS", default_value_t = 100_000)]
    max_input_tokens: u64,
    /// Compact the conversation when a call would send more than this many
    /// turns.
    #[arg(long, env = "TRUSO_MAX_TURNS", default_value_t = 200)]
    max_turns: usize,
    /// How many of the latest turns a compaction keeps verbatim; at least 1
    /// and below `--max-turns`.
    #[arg(long, env = "TRUSO_KEEP_RECENT", default_value_t = DEFAULT_KEEP_RECENT)]
    keep_recent: usize,
}

/// The provider and model `args` choose. Keys come from the environment.
fn provider(args: &Args) -> anyhow::Result<(Arc<dyn LlmProvider>, String)> {
    Ok(match args.llm {
        Llm::Anthropic => {
            let provider = AnthropicProvider::from_env().context("Anthropic provider")?;
            let model = args
                .model
                .clone()
                .unwrap_or_else(|| DEFAULT_MODEL.to_owned());
            (Arc::new(provider), model)
        }
        Llm::Openai => {
            let model = args
                .model
                .clone()
                .context("TRUSO_MODEL is required for the OpenAI provider")?;
            let url = args
                .openai_base_url
                .clone()
                .context("OPENAI_BASE_URL is required for the OpenAI provider")?;
            let key = std::env::var(OPENAI_KEY_VAR).ok();
            let provider = OpenAiProvider::new(url, key).context("OpenAI provider")?;
            (Arc::new(provider), model)
        }
    })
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
    let policy = ConversationPolicy {
        max_input_tokens: Some(args.max_input_tokens),
        max_turns: Some(args.max_turns),
        keep_recent: args.keep_recent,
        summariser: Arc::new(RollingSummariser {
            model: model.clone(),
            max_tokens: MAX_TOKENS,
        }),
        others: Vec::new(),
    };
    anyhow::ensure!(set_model(model), "the model is already set");
    let mut opts = AgentOptions::new(args.partitions)
        .tools([LOOKUP])
        .encrypted(args.encrypted)
        .conversation(policy);
    if let Some(name) = args.name {
        opts = opts.name(name);
    }
    let mut builder = Node::builder()
        .storage(truso_backends::from_env().await?)
        .llm(llm)
        .tool(Arc::new(http_tool(&args.tool_url)?))
        .register::<ChatAgent>(opts);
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
