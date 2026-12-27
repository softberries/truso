//! The HTTP server: its state, its routes and [`serve`].

use std::future::Future;
use std::sync::Arc;

use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use truso_storage::Storage;

use crate::config::GatewayConfig;
use crate::error::{ApiError, Code, GatewayError};

/// What every request is handled with.
pub(crate) struct AppState {
    pub(crate) storage: Arc<dyn Storage>,
    /// `config.types` are the served agent types.
    pub(crate) config: GatewayConfig,
}

/// Runs the gateway over `storage` until `shutdown` resolves; it then stops
/// accepting and returns once the open requests are answered.
///
/// Fails with [`GatewayError::Config`], before listening, if no types are
/// given, if `tokens` is `None` and the listen address is not loopback, or
/// if a type is not set up in storage; with [`GatewayError::Storage`] if
/// storage cannot be asked; with [`GatewayError::Io`] if it cannot listen.
pub async fn serve(
    storage: Arc<dyn Storage>,
    config: GatewayConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), GatewayError> {
    let config_error = |msg: &str| Err(GatewayError::Config(msg.to_owned()));
    if config.types.is_empty() {
        return config_error("no agent types to serve");
    }
    let loopback = config.listen.ip().is_loopback();
    if config.tokens.is_none() && !loopback {
        return config_error("without tokens the gateway listens on a loopback address only");
    }
    let state = Arc::new(AppState { storage, config });
    for agent_type in &state.config.types {
        let found = state.storage.find_partitions(agent_type).await;
        if found.map_err(GatewayError::Storage)?.is_none() {
            return config_error(&format!(
                "agent type `{}` is not set up in storage",
                agent_type.escape_debug()
            ));
        }
    }
    let listener = TcpListener::bind(state.config.listen)
        .await
        .map_err(GatewayError::Io)?;
    let listen = state.config.listen;
    if !loopback {
        tracing::warn!(
            %listen,
            "serving plain HTTP beyond loopback: put a TLS proxy in front"
        );
    }
    tracing::info!(%listen, "gateway listening");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(GatewayError::Io)
}

/// The routes. Anything else, a known path with another method included, is
/// 404 `not_found`.
fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(ok))
        // Ready as soon as it listens; followers will decide this.
        .route("/readyz", get(ok))
        .fallback(not_found)
        .method_not_allowed_fallback(not_found)
        .with_state(state)
}

async fn ok() -> Json<Value> {
    Json(json!({"status": "ok"}))
}

async fn not_found() -> ApiError {
    ApiError::new(Code::NotFound)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `serve` refuses before it asks storage (which is not reachable)
    /// or listens.
    async fn refusal(config: GatewayConfig) -> String {
        let storage = truso_backends::from_vars(|key| {
            (key == "TRUSO_KAFKA_BOOTSTRAP").then(|| "127.0.0.1:1".to_owned())
        })
        .await
        .unwrap();
        match serve(storage, config, std::future::ready(())).await {
            Err(GatewayError::Config(msg)) => msg,
            other => panic!("not refused: {other:?}"),
        }
    }

    #[tokio::test]
    async fn serve_refuses_no_types_and_no_tokens_beyond_loopback() {
        let config = GatewayConfig::default();
        assert!(refusal(config).await.contains("types"));
        for listen in ["0.0.0.0:0", "[::]:0", "192.0.2.1:8080"] {
            let config = GatewayConfig {
                listen: listen.parse().unwrap(),
                types: vec!["counter".to_owned()],
                ..GatewayConfig::default()
            };
            assert!(refusal(config).await.contains("loopback"), "{listen}");
        }
    }
}
