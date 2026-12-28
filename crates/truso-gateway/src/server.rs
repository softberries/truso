//! The HTTP server: its state, its routes and [`serve`].

use std::collections::HashMap;
use std::fmt::Debug;
use std::future::{Future, IntoFuture};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::header;
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::serve::Listener;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, SemaphorePermit, oneshot};
use tokio::time::timeout;
use truso_storage::{CommandSink, Storage};

use crate::config::GatewayConfig;
use crate::error::{ApiError, Code, GatewayError};
use crate::hub::Hub;
use crate::stall::NoStall;
use crate::{openapi, routes};

/// Longest the open requests are waited for once the gateway stops.
const MAX_SHUTDOWN: Duration = Duration::from_secs(10);

/// What every request is handled with.
pub(crate) struct AppState {
    pub(crate) storage: Arc<dyn Storage>,
    /// `config.types` are the served agent types.
    pub(crate) config: GatewayConfig,
    pub(crate) hub: Arc<Hub>,
    /// Of every served type; opening one can take a client of its own.
    pub(crate) sinks: HashMap<String, Arc<dyn CommandSink>>,
    /// The places of the listings read at once.
    reads: Semaphore,
}

impl AppState {
    /// Fails with [`GatewayError::Storage`] if a type's commands cannot be
    /// sent.
    pub(crate) fn new(
        storage: Arc<dyn Storage>,
        config: GatewayConfig,
        hub: Arc<Hub>,
    ) -> Result<AppState, GatewayError> {
        let mut sinks = HashMap::new();
        for agent_type in &config.types {
            let sink = storage.command_sink(agent_type);
            sinks.insert(agent_type.clone(), sink.map_err(GatewayError::Storage)?);
        }
        let reads = Semaphore::new(config.max_reads.min(Semaphore::MAX_PERMITS));
        Ok(AppState {
            storage,
            config,
            hub,
            sinks,
            reads,
        })
    }

    /// A place among the listings read at once, to be held until storage has
    /// answered. Fails with `overloaded` if none is free.
    pub(crate) fn reserve_read(&self) -> Result<SemaphorePermit<'_>, ApiError> {
        let place = self.reads.try_acquire();
        place.map_err(|_| ApiError::new(Code::Overloaded))
    }
}

/// Runs the gateway over `storage` until `shutdown` resolves; it then stops
/// accepting, ends the open waits and streams, and returns once the open
/// requests are answered. After 10 s it cuts the connections still open and
/// returns `Ok` all the same. If `shutdown` resolves before it listens, it
/// returns `Ok` at once.
///
/// It listens before it is ready: `GET /readyz` answers 503 while a partition
/// of a served type is not followed, and every other route but `GET /healthz`
/// and `GET /openapi.json` answers 503 until all of them have been followed
/// once.
///
/// Fails with [`GatewayError::Config`], before listening, if no types are
/// given, if a type is given twice, if `tokens` is `None` and the listen
/// address is not loopback, or if a type is not set up in storage; with
/// [`GatewayError::Storage`] if storage cannot be asked; with
/// [`GatewayError::Io`] if it cannot listen.
pub async fn serve(
    storage: Arc<dyn Storage>,
    config: GatewayConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), GatewayError> {
    let refuse = |msg: &str| Err(GatewayError::Config(msg.to_owned()));
    if config.types.is_empty() {
        return refuse("no agent types to serve");
    }
    let loopback = config.listen.ip().is_loopback();
    if config.tokens.is_none() && !loopback {
        return refuse("without tokens the gateway listens on a loopback address only");
    }
    for (i, agent_type) in config.types.iter().enumerate() {
        if config.types[..i].contains(agent_type) {
            return refuse(&format!(
                "agent type `{}` is listed twice",
                agent_type.escape_debug()
            ));
        }
    }
    let start_hub = async {
        for agent_type in &config.types {
            let found = storage.find_partitions(agent_type).await;
            if found.map_err(GatewayError::Storage)?.is_none() {
                return Err(GatewayError::Config(format!(
                    "agent type `{}` is not set up in storage",
                    agent_type.escape_debug()
                )));
            }
        }
        Hub::start(Arc::clone(&storage), &config).await
    };
    // Watched from here on: the caller may already have taken the signals
    // over, and storage can be slow to answer.
    let mut shutdown = Box::pin(shutdown);
    let hub = tokio::select! {
        biased;
        () = &mut shutdown => return Ok(()),
        started = start_hub => started?,
    };
    let listen = config.listen;
    let state = Arc::new(AppState::new(storage, config, Arc::clone(&hub))?);
    let listener = TcpListener::bind(listen).await.map_err(GatewayError::Io)?;
    if !loopback {
        tracing::warn!(
            %listen,
            "serving plain HTTP beyond loopback: put a TLS proxy in front"
        );
    }
    tracing::info!(%listen, "gateway listening");
    let ran = run(listener, router(state), &hub, shutdown).await;
    ran.map_err(GatewayError::Io)
}

/// Answers the connections of `listener` until `shutdown` resolves and what
/// was open then has ended, or [`MAX_SHUTDOWN`] has passed.
pub(crate) async fn run<L>(
    listener: L,
    router: Router,
    hub: &Hub,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()>
where
    L: Listener,
    L::Addr: Debug,
{
    // The connections have tasks of their own: dropping `_open`, on whatever
    // way out of here, cuts those that are left.
    let (listener, _open) = NoStall::new(listener);
    let (stop, stopped) = oneshot::channel::<()>();
    let served = axum::serve(listener, router).with_graceful_shutdown(async {
        let _ = stopped.await;
    });
    let mut served = served.into_future();
    tokio::select! {
        ended = &mut served => return ended,
        () = shutdown => {}
    }
    let _ = stop.send(());
    // The open requests are waited for: the waits and streams among them end.
    let ended = async { tokio::join!(hub.shutdown(), served).1 };
    timeout(MAX_SHUTDOWN, ended).await.unwrap_or_else(|_| {
        tracing::warn!("requests still open at shutdown: their connections are cut");
        Ok(())
    })
}

/// The routes. Anything else, a known path with another method included, is
/// 404 `not_found`.
pub(crate) fn router(state: Arc<AppState>) -> Router {
    let headroom = state.config.body_headroom_bytes;
    let max_body = state.storage.max_record_bytes().saturating_sub(headroom);
    let document = Bytes::from(openapi::document(&state.config, max_body).to_string());
    let document = ([(header::CONTENT_TYPE, "application/json")], document);
    Router::new()
        .merge(routes::v1(&state))
        .fallback(not_found)
        // These two apply to what is above them only.
        .layer(from_fn_with_state(Arc::clone(&state), once_ready))
        // Around the one above: a write that refuses is logged too.
        .layer(from_fn_with_state(Arc::clone(&state), routes::log_writes))
        .route("/healthz", get(ok))
        .route("/readyz", get(readyz))
        .route("/openapi.json", get(async move || document.clone()))
        .method_not_allowed_fallback(not_found)
        // A route that reads a body answers one over it with 413.
        .layer(DefaultBodyLimit::max(max_body))
        // Around everything that answers.
        .layer(from_fn(routes::count_requests))
        .with_state(state)
}

/// Answers 503 `not_ready` until every served type has been ready once. Later
/// a request finds out itself whether what it needs is.
async fn once_ready(State(state): State<Arc<AppState>>, request: Request, next: Next) -> Response {
    if state.hub.was_ready() {
        next.run(request).await
    } else {
        ApiError::new(Code::NotReady).into_response()
    }
}

async fn ok() -> Json<Value> {
    Json(json!({"status": "ok"}))
}

async fn readyz(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    if state.hub.all_ready() {
        Ok(ok().await)
    } else {
        Err(ApiError::new(Code::NotReady))
    }
}

async fn not_found() -> ApiError {
    ApiError::new(Code::NotFound)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::Body;
    use tokio::sync::Notify;
    use tokio::time::timeout;
    use tower::ServiceExt;

    use super::*;
    use crate::testing::{Scripted, What};

    #[tokio::test]
    async fn shutdown_ends_a_type_check_that_never_answers() {
        let asked = Arc::new(Notify::new());
        let config = GatewayConfig {
            types: vec!["counter".to_owned()],
            ..GatewayConfig::default()
        };
        let stop = Arc::clone(&asked);
        let served = serve(Scripted::silent(asked), config, async move {
            stop.notified().await;
        });
        let served = timeout(Duration::from_secs(10), served).await;
        assert!(matches!(served, Ok(Ok(()))), "{served:?}");
    }

    /// The status and the error code, if any, of `method path`.
    async fn ask(router: &Router, method: &str, path: &str) -> (u16, String) {
        let request = Request::builder().method(method).uri(path);
        let request = request.body(Body::empty()).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), 1024).await;
        let body: Value = serde_json::from_slice(&body.unwrap()).unwrap();
        let code = body["error"]["code"].as_str().unwrap_or_default();
        (status, code.to_owned())
    }

    #[tokio::test(start_paused = true)]
    async fn answers_not_ready_until_every_follower_is_open() {
        let storage = Scripted::new(2);
        storage.refuse_open("counter", What::Outputs, 1, true);
        let config = GatewayConfig {
            types: vec!["counter".to_owned()],
            ..GatewayConfig::default()
        };
        let hub = Hub::start(Arc::clone(&storage) as _, &config)
            .await
            .unwrap();
        let state = AppState::new(Arc::clone(&storage) as _, config, hub).unwrap();
        let router = router(Arc::new(state));
        let not_ready = (503, "not_ready".to_owned());
        let not_found = (404, "not_found".to_owned());
        let ok = (200, String::new());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(ask(&router, "GET", "/healthz").await, ok);
        assert_eq!(ask(&router, "GET", "/readyz").await, not_ready);
        assert_eq!(ask(&router, "GET", "/v1/nothing").await, not_ready);

        storage.refuse_open("counter", What::Outputs, 1, false);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(ask(&router, "GET", "/readyz").await, ok);
        assert_eq!(ask(&router, "GET", "/v1/nothing").await, not_found);
        assert_eq!(ask(&router, "POST", "/healthz").await, not_found);

        // Down again: only what needs the follower is refused.
        storage.refuse_open("counter", What::Outputs, 1, true);
        storage.fail_next("counter", What::Outputs, 1, 2);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(ask(&router, "GET", "/readyz").await, not_ready);
        assert_eq!(ask(&router, "GET", "/healthz").await, ok);
        assert_eq!(ask(&router, "GET", "/v1/nothing").await, not_found);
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

    /// What `serve` refuses before it asks storage or looks at the shutdown,
    /// which is there from the start.
    async fn refusal(config: GatewayConfig) -> String {
        match serve(Scripted::new(1), config, std::future::ready(())).await {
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
