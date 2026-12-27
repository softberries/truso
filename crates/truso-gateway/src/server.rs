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
/// accepting and returns once the open requests are answered. If `shutdown`
/// resolves before it listens, it returns `Ok` at once.
///
/// Fails with [`GatewayError::Config`], before listening, if no types are
/// given, if a type is given twice, if `tokens` is `None` and the listen address is not loopback, or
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
    for (i, agent_type) in config.types.iter().enumerate() {
        if config.types[..i].contains(agent_type) {
            return config_error(&format!(
                "agent type `{}` is listed twice",
                agent_type.escape_debug()
            ));
        }
    }
    let state = Arc::new(AppState { storage, config });
    let types_are_set_up = async {
        for agent_type in &state.config.types {
            let found = state.storage.find_partitions(agent_type).await;
            if found.map_err(GatewayError::Storage)?.is_none() {
                return config_error(&format!(
                    "agent type `{}` is not set up in storage",
                    agent_type.escape_debug()
                ));
            }
        }
        Ok(())
    };
    // Watched from here on: the caller may already have taken the signals
    // over, and storage can be slow to answer.
    let mut shutdown = Box::pin(shutdown);
    tokio::select! {
        biased;
        () = &mut shutdown => return Ok(()),
        checked = types_are_set_up => checked?,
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
    use std::time::Duration;

    use tokio::sync::Notify;
    use tokio::time::timeout;
    use truso_storage::{
        BoxFuture, CommandSink, CommandSource, FollowFrom, JournalFollow, JournalRead, KeyRead,
        OutputFollow, OutputSource, OwnerMap, SnapshotRead, StorageError,
    };

    use super::*;

    /// A storage whose `find_partitions` says it was called and then never
    /// answers. Nothing else of it is used.
    struct Silent(Arc<Notify>);

    impl Storage for Silent {
        fn find_partitions<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<i32>, StorageError>> {
            Box::pin(async move {
                self.0.notify_one();
                std::future::pending().await
            })
        }
        fn ensure<'a>(&'a self, _: &'a str, _: i32) -> BoxFuture<'a, Result<(), StorageError>> {
            unimplemented!()
        }
        fn partition_count<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<i32, StorageError>> {
            unimplemented!()
        }
        fn commands<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
            unimplemented!()
        }
        fn command_sink(&self, _: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
            unimplemented!()
        }
        fn reader(&self) -> Arc<dyn JournalRead> {
            unimplemented!()
        }
        fn owners(&self) -> Arc<dyn OwnerMap> {
            unimplemented!()
        }
        fn outputs<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>> {
            unimplemented!()
        }
        fn follow_journal<'a>(
            &'a self,
            _: &'a str,
            _: i32,
            _: FollowFrom,
        ) -> BoxFuture<'a, Result<Box<dyn JournalFollow>, StorageError>> {
            unimplemented!()
        }
        fn follow_outputs<'a>(
            &'a self,
            _: &'a str,
            _: i32,
            _: FollowFrom,
        ) -> BoxFuture<'a, Result<Box<dyn OutputFollow>, StorageError>> {
            unimplemented!()
        }
        fn max_record_bytes(&self) -> usize {
            unimplemented!()
        }
        fn keys(&self) -> Arc<dyn KeyRead> {
            unimplemented!()
        }
        fn snapshots(&self) -> Arc<dyn SnapshotRead> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn shutdown_ends_a_type_check_that_never_answers() {
        let asked = Arc::new(Notify::new());
        let config = GatewayConfig {
            types: vec!["counter".to_owned()],
            ..GatewayConfig::default()
        };
        let stop = Arc::clone(&asked);
        let served = serve(Arc::new(Silent(asked)), config, async move {
            stop.notified().await;
        });
        let served = timeout(Duration::from_secs(10), served).await;
        assert!(matches!(served, Ok(Ok(()))), "{served:?}");
    }

    #[tokio::test]
    async fn serve_refuses_a_repeated_type() {
        let config = GatewayConfig {
            types: ["counter", "ledger", "counter"].map(str::to_owned).to_vec(),
            ..GatewayConfig::default()
        };
        let msg = refusal(config).await;
        assert!(msg.contains("`counter`") && msg.contains("twice"), "{msg}");
    }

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
