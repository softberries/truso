//! Runs the greeter agent on a Truso node until Ctrl-C or SIGTERM.
//!
//! Reads the storage from `TRUSO_STORAGE` (`kafka`, the default, reached
//! through `TRUSO_KAFKA_BOOTSTRAP`; or `postgres`, through
//! `TRUSO_POSTGRES_URL`; see `truso-backends`), the partition count from
//! `TRUSO_PARTITIONS` (required) and an optional agent type name from
//! `TRUSO_AGENT_NAME`. `TRUSO_STORE` (`memory` or `redb`) and
//! `TRUSO_STATE_DIR` choose the local state store; without `TRUSO_STORE` the
//! library default applies: redb with a state directory, memory without.
//!
//! `TRUSO_LLM` chooses the LLM. `fake` (the default) answers with an echo of
//! the prompt, after `TRUSO_FAKE_LLM_DELAY_MS` milliseconds (default 0), and
//! needs no key. `anthropic` reads its key from `ANTHROPIC_API_KEY`. `openai`
//! sends requests to `OPENAI_BASE_URL` (required, such as
//! `https://api.openai.com/v1`) with the key in `OPENAI_API_KEY` if set. Both
//! need the model's name in `TRUSO_LLM_MODEL`. Keys are read from the
//! environment only, and never printed or logged.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, ValueEnum};
use starter::{Greeter, set_model};
use tracing_subscriber::EnvFilter;
use truso_effects::{AnthropicProvider, FakeLlm, LlmProvider, OpenAiProvider};
use truso_runtime::{AgentOptions, Node, StoreKind};

/// Environment variable holding the OpenAI-compatible server's key.
const OPENAI_KEY_VAR: &str = "OPENAI_API_KEY";

/// Which LLM the node calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Llm {
    /// A fake that echoes the prompt; needs no key.
    Fake,
    /// The Anthropic Messages API.
    Anthropic,
    /// An OpenAI-compatible chat completions server.
    Openai,
}

/// Runs the greeter agent until Ctrl-C or SIGTERM.
#[derive(Parser)]
struct Args {
    /// The LLM the node calls.
    #[arg(long, env = "TRUSO_LLM", value_enum, default_value_t = Llm::Fake)]
    llm: Llm,
    /// The model to ask; required unless the LLM is `fake`.
    #[arg(long, env = "TRUSO_LLM_MODEL")]
    llm_model: Option<String>,
    /// Base URL of the OpenAI-compatible server; required for `openai`.
    #[arg(long, env = "OPENAI_BASE_URL")]
    openai_base_url: Option<String>,
    /// Milliseconds the fake LLM takes to answer; 0 answers at once.
    #[arg(long, env = "TRUSO_FAKE_LLM_DELAY_MS", default_value_t = 0)]
    fake_llm_delay_ms: u64,
    /// Partition count of the agent type.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Agent type name in the storage; defaults to `greeter`.
    #[arg(long, env = "TRUSO_AGENT_NAME")]
    name: Option<String>,
    /// Local state store, `memory` or `redb`; the library default if unset
    /// (redb with a state directory, else memory).
    #[arg(long, env = "TRUSO_STORE")]
    store: Option<StoreKind>,
    /// Directory of the local state store; required unless the store is `memory`.
    #[arg(long, env = "TRUSO_STATE_DIR")]
    state_dir: Option<PathBuf>,
}

/// The LLM `args` choose. Keys come from the environment.
fn provider(args: &Args) -> anyhow::Result<Arc<dyn LlmProvider>> {
    if args.llm != Llm::Fake && args.llm_model.is_none() {
        anyhow::bail!("TRUSO_LLM_MODEL is required for a real LLM");
    }
    Ok(match args.llm {
        Llm::Fake => {
            let delay = Duration::from_millis(args.fake_llm_delay_ms);
            Arc::new(FakeLlm::with_delay(delay))
        }
        Llm::Anthropic => Arc::new(AnthropicProvider::from_env().context("Anthropic provider")?),
        Llm::Openai => {
            let url = args
                .openai_base_url
                .clone()
                .context("OPENAI_BASE_URL is required for the OpenAI provider")?;
            let key = std::env::var(OPENAI_KEY_VAR).ok();
            Arc::new(OpenAiProvider::new(url, key).context("OpenAI provider")?)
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
    let llm = provider(&args)?;
    if let Some(model) = args.llm_model {
        anyhow::ensure!(set_model(model), "the model is already set");
    }
    let mut opts = AgentOptions::new(args.partitions);
    if let Some(name) = args.name {
        opts = opts.name(name);
    }
    let mut builder = Node::builder()
        .storage(truso_backends::from_env().await?)
        .llm(llm)
        .register::<Greeter>(opts);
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
