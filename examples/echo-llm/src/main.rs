//! Runs the echo-LLM agent on a Truso node, with a fake LLM, until Ctrl-C.
//!
//! Reads the Kafka connection from `TRUSO_KAFKA_BOOTSTRAP`, the partition
//! count from `TRUSO_PARTITIONS` (required) and an optional agent type name
//! from `TRUSO_AGENT_NAME`.

use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use echo_llm::EchoLlm;
use tracing_subscriber::EnvFilter;
use truso_effects::FakeLlm;
use truso_journal::KafkaConfig;
use truso_runtime::{AgentOptions, Node};

/// Runs the echo-LLM agent with a fake LLM until Ctrl-C.
#[derive(Parser)]
struct Args {
    /// Partition count of the agent type's topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Agent type name used in topic names; defaults to `echo-llm`.
    #[arg(long, env = "TRUSO_AGENT_NAME")]
    name: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    let mut opts = AgentOptions::new(args.partitions);
    if let Some(name) = args.name {
        opts = opts.name(name);
    }
    let node = Node::builder()
        .kafka(KafkaConfig::from_env()?)
        .llm(Arc::new(FakeLlm::new()))
        .register::<EchoLlm>(opts)
        .build()?;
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
