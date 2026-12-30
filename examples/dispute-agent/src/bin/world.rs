//! Runs the demo's `world` server. It listens on `WORLD_LISTEN`
//! (`0.0.0.0:8700` unless set) and logs through `tracing` (`RUST_LOG`).

use anyhow::Context as _;
use dispute_agent::world::World;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

const DEFAULT_LISTEN: &str = "0.0.0.0:8700";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let listen = std::env::var("WORLD_LISTEN").unwrap_or_else(|_| DEFAULT_LISTEN.to_owned());
    let listener = TcpListener::bind(&listen)
        .await
        .with_context(|| format!("cannot listen on {listen}"))?;
    tracing::info!(address = %listener.local_addr()?, "world is listening");
    let mut terminate = signal(SignalKind::terminate())?;
    // Held requests are not waited for: their callers see the connection end.
    tokio::select! {
        served = axum::serve(listener, World::new().router()) => served.context("cannot serve"),
        _ = terminate.recv() => Ok(()),
        interrupted = tokio::signal::ctrl_c() => interrupted.context("cannot wait for Ctrl-C"),
    }
}
