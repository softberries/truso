//! The routes below `/v1`.

use std::sync::Arc;

use axum::Router;
use axum::extract::rejection::RawPathParamsRejection;
use axum::extract::{MatchedPath, Query, RawPathParams, Request, State};
use axum::http::{Method, Uri};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodFilter, MethodRouter, on};
use tokio::time::timeout;
use tracing::field::{Value, display};

use crate::auth::identify;
use crate::error::{ApiError, Code};
use crate::hub::WaitError;
use crate::server::AppState;

mod read;
mod send;
mod stream;

use send::Write;

/// Counter, by `route` and `status`: requests.
const REQUESTS: &str = "truso_gateway_requests_total";
/// The `route` of a request to none, whose path is the client's text.
const NO_ROUTE: &str = "unmatched";
/// The status, in the log and the metrics, of a request that ended without
/// an answer.
const DISCONNECTED: &str = "disconnected";

const AGENT_OUTPUTS: &str = "/v1/types/{type}/agents/{id}/outputs";
const JOURNAL: &str = "/v1/types/{type}/agents/{id}/journal";
const TYPE_OUTPUTS: &str = "/v1/types/{type}/outputs";
const DEAD: &str = "/v1/types/{type}/dead";
const OWNERS: &str = "/v1/types/{type}/owners";

const ROUTES: [(&str, &str); 9] = [
    ("POST", Write::Command.route()),
    ("POST", Write::Reply.route()),
    ("POST", Write::Erase.route()),
    ("POST", Write::Regenerate.route()),
    ("GET", AGENT_OUTPUTS),
    ("GET", JOURNAL),
    ("GET", TYPE_OUTPUTS),
    ("GET", DEAD),
    ("GET", OWNERS),
];

/// The method and the path template of every route below `/v1`. The router is
/// made from it and the OpenAPI document tested against it.
pub(crate) fn route_table() -> &'static [(&'static str, &'static str)] {
    &ROUTES
}

/// What answers an entry of the [`route_table`].
///
/// # Panics
///
/// If the entry has no handler: the gateway does not start then.
fn handler(method: &str, path: &str) -> MethodRouter<Arc<AppState>> {
    let method = match method {
        "GET" => MethodFilter::GET,
        "POST" => MethodFilter::POST,
        _ => panic!("no method filter for {method}"),
    };
    if let Some(write) = Write::of(path) {
        return send::handler(write, method);
    }
    match path {
        AGENT_OUTPUTS => on(method, read::outputs),
        JOURNAL => on(method, read::journal),
        TYPE_OUTPUTS => on(method, stream::of_type),
        DEAD => on(method, read::dead),
        OWNERS => on(method, read::owners),
        _ => panic!("no handler for {path}"),
    }
}

/// Every route below `/v1`. The router puts [`log_writes`] around them.
pub(crate) fn v1(state: &Arc<AppState>) -> Router<Arc<AppState>> {
    let table = route_table().iter();
    table
        .fold(Router::new(), |router, (method, path)| {
            router.route(path, handler(method, path))
        })
        .layer(from_fn(refuse_truso_headers))
        .layer(from_fn_with_state(Arc::clone(state), time_out))
}

/// Answers a request that has no answer in time as if storage had failed: it
/// is what the request waits for. One that waits for the outcome of its
/// command has a timeout of its own, and one for storing it. A stream is
/// answered once it is open.
async fn time_out(State(state): State<Arc<AppState>>, request: Request, next: Next) -> Response {
    if send::waits(request.uri()) {
        return next.run(request).await;
    }
    let answer = timeout(state.config.request_timeout, next.run(request)).await;
    answer.unwrap_or_else(|_| ApiError::new(Code::StorageUnavailable).into_response())
}

/// Counts each request, once.
pub(crate) async fn count_requests(
    route: Option<MatchedPath>,
    request: Request,
    next: Next,
) -> Response {
    let mut counted = Counted {
        route: route.map_or_else(|| NO_ROUTE.to_owned(), |route| route.as_str().to_owned()),
        status: None,
    };
    let response = next.run(request).await;
    counted.status = Some(response.status().as_u16());
    response
}

/// A request, counted when this is dropped, as in [`WriteLine`].
struct Counted {
    /// The template, never the path.
    route: String,
    /// Of the response, if there was one.
    status: Option<u16>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        let route = std::mem::take(&mut self.route);
        let status = self.status.map(|status| status.to_string());
        let status = status.unwrap_or_else(|| DISCONNECTED.to_owned());
        metrics::counter!(REQUESTS, "route" => route, "status" => status).increment(1);
    }
}

fn bad_request<E>(_: E) -> ApiError {
    ApiError::new(Code::BadRequest)
}

/// The query parameters, in order, repeated ones included.
fn parameters(uri: &Uri) -> Result<Vec<(String, String)>, ApiError> {
    let query = Query::try_from_uri(uri).map_err(bad_request)?;
    Ok(query.0)
}

/// The answer to a request the hub gives no wait or stream.
fn refused(e: WaitError) -> ApiError {
    ApiError::new(match e {
        WaitError::Overloaded => Code::Overloaded,
        WaitError::NotReady | WaitError::ShuttingDown | WaitError::Timeout => Code::NotReady,
    })
}

/// Answers 400 to a request with a header named `truso-…`, in any case:
/// on a stored command such a header orders the runtime, and only the
/// gateway sets one.
async fn refuse_truso_headers(request: Request, next: Next) -> Response {
    let mut names = request.headers().keys();
    // Header names are in lower case here.
    if names.any(|name| name.as_str().starts_with("truso-")) {
        return ApiError::new(Code::BadRequest).into_response();
    }
    next.run(request).await
}

/// Logs each request to a [`Write`] route, once: who asked, in which role,
/// for which type, where, and the status. Never an id or a query.
///
/// It goes around whatever can answer such a request.
pub(crate) async fn log_writes(
    State(state): State<Arc<AppState>>,
    route: Option<MatchedPath>,
    params: Result<RawPathParams, RawPathParamsRejection>,
    request: Request,
    next: Next,
) -> Response {
    let write = route.and_then(|route| Write::of(route.as_str()));
    let Some(write) = write.filter(|_| request.method() == Method::POST) else {
        return next.run(request).await;
    };
    let caller = identify(&state, request.headers());
    let agent_type = params.iter().flatten().find(|(name, _)| *name == "type");
    let agent_type = agent_type
        .map(|(_, value)| value)
        .filter(|value| state.config.types.iter().any(|t| t == value));
    let mut line = WriteLine {
        token: caller.map_or_else(|_| "-".to_owned(), |caller| caller.name),
        write,
        agent_type: agent_type.unwrap_or("-").to_owned(),
        status: None,
    };
    let response = next.run(request).await;
    line.status = Some(response.status().as_u16());
    response
}

/// The log line of a write request, written when it is dropped: a client that
/// disconnects ends its request without a response, and the command may be
/// stored by then.
struct WriteLine {
    /// The name of the token's entry; `-` for an unknown token.
    token: String,
    write: Write,
    /// `-` for one that is not served, which is the client's text.
    agent_type: String,
    /// Of the response, if there was one.
    status: Option<u16>,
}

impl Drop for WriteLine {
    fn drop(&mut self) {
        let status: &dyn Value = match &self.status {
            Some(status) => status,
            None => &display(DISCONNECTED),
        };
        tracing::info!(
            token = self.token,
            role = self.write.role().as_str(),
            agent_type = self.agent_type,
            route = self.write.route(),
            status,
            "write request"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::{Body, Bytes};
    use axum::http::header;
    use futures_util::stream::unfold;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use tokio::time::{Instant, sleep, timeout};
    use tower::ServiceExt;
    use truso_storage::StorageError;

    use super::*;
    use crate::config::{GatewayConfig, Tokens};
    use crate::hub::Hub;
    use crate::server::router;
    use crate::testing::{BACKEND_TEXT, Logged, Scripted, What};

    const TYPE: &str = "counter";

    /// The part of a line after the token's name.
    const ERASE: &str =
        r#"role="erase" agent_type="counter" route="/v1/types/{type}/agents/{id}/erase" status="#;

    /// A gateway whose one token is not known to any request, or, without
    /// `tokens`, one everybody is `anonymous` to.
    async fn gateway(storage: &Arc<Scripted>, tokens: bool) -> Router {
        let file = format!(
            "[[token]]\nname = \"app\"\nsha256 = \"{}\"\nroles = [\"erase\"]\ntypes = [\"*\"]\n",
            "0".repeat(64)
        );
        let config = GatewayConfig {
            types: vec![TYPE.to_owned()],
            tokens: tokens.then(|| Tokens::from_toml(&file).unwrap()),
            ..GatewayConfig::default()
        };
        let hub = Hub::start(Arc::clone(storage) as _, &config);
        let hub = hub.await.unwrap();
        sleep(Duration::from_secs(1)).await;
        let state = AppState::new(Arc::clone(storage) as _, config, hub);
        router(Arc::new(state.unwrap()))
    }

    fn erase(query: &str) -> Request {
        let request = Request::post(format!("/v1/types/{TYPE}/agents/a/erase{query}"));
        request.body(Body::empty()).unwrap()
    }

    /// The events of the write routes, without time and target.
    fn lines(logged: &Logged) -> Vec<String> {
        let text = logged.text();
        let events = text
            .lines()
            .filter_map(|line| line.split_once("truso_gateway::routes: "));
        events.map(|(_, event)| event.to_owned()).collect()
    }

    /// While its command is stored, and while it waits for the outcome.
    #[tokio::test(start_paused = true)]
    async fn dropped_request_logs_one_line() {
        let logged = Logged::default();
        let _collecting = logged.collect();
        let storage = Scripted::new(1);
        let router = gateway(&storage, false).await;
        for held in [true, false] {
            storage.hold_sends(held);
            let asked = router.clone().oneshot(erase("?wait=processed"));
            let dropped = timeout(Duration::from_secs(1), asked).await;
            assert!(dropped.is_err(), "it was answered");
        }
        assert_eq!(storage.sent().len(), 1);
        let line = format!(r#"write request token="anonymous" {ERASE}disconnected"#);
        assert_eq!(lines(&logged), [line.clone(), line]);
    }

    #[tokio::test(start_paused = true)]
    async fn write_refused_before_the_gateway_was_ready_logs_one_line() {
        let logged = Logged::default();
        let _collecting = logged.collect();
        for (tokens, name) in [(false, "anonymous"), (true, "-")] {
            let storage = Scripted::new(1);
            storage.refuse_open(TYPE, What::Outputs, 0, true);
            let router = gateway(&storage, tokens).await;
            let answer = router.clone().oneshot(erase("")).await.unwrap();
            assert_eq!(answer.status().as_u16(), 503);
            assert_eq!(storage.sends_asked(), 0);
            // Not a write: no line.
            let other = Request::get("/v1/nothing").body(Body::empty()).unwrap();
            let other = router.oneshot(other).await.unwrap();
            assert_eq!(other.status().as_u16(), 503);
            let line = format!(r#"write request token="{name}" {ERASE}503"#);
            assert_eq!(lines(&logged).last(), Some(&line));
        }
        assert_eq!(lines(&logged).len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn each_storage_error_maps_to_its_status_without_backend_text() {
        type MakeError = fn() -> StorageError;
        let cases: [(MakeError, u16, &str); 6] = [
            (
                || StorageError::Abortable(BACKEND_TEXT.to_owned()),
                503,
                "storage_unavailable",
            ),
            (|| StorageError::RecordTooLarge, 413, "payload_too_large"),
            (|| StorageError::Fenced, 500, "storage_error"),
            (
                || StorageError::Fatal(BACKEND_TEXT.to_owned()),
                500,
                "storage_error",
            ),
            (
                || StorageError::Config(BACKEND_TEXT.to_owned()),
                500,
                "storage_error",
            ),
            (
                || StorageError::LayoutMismatch {
                    object: BACKEND_TEXT.to_owned(),
                    setting: BACKEND_TEXT.to_owned(),
                    expected: BACKEND_TEXT.to_owned(),
                    found: BACKEND_TEXT.to_owned(),
                },
                500,
                "storage_error",
            ),
        ];
        let logged = Logged::default();
        let _collecting = logged.collect();
        let storage = Scripted::new(1);
        let router = gateway(&storage, false).await;
        for (error, status, code) in cases {
            storage.fail_reads(error);
            for route in ["agents/a/outputs", "agents/a/journal", "dead", "owners"] {
                let request = Request::get(format!("/v1/types/{TYPE}/{route}"));
                let request = request.body(Body::empty()).unwrap();
                let answer = router.clone().oneshot(request).await.unwrap();
                assert_eq!(answer.status().as_u16(), status, "{route}");
                let body = axum::body::to_bytes(answer.into_body(), 1_000).await;
                let body = String::from_utf8(body.unwrap().to_vec()).unwrap();
                assert!(body.contains(&format!(r#""code":"{code}""#)), "{body}");
                assert!(!body.contains(BACKEND_TEXT), "{body}");
            }
        }
        assert!(!logged.text().contains(BACKEND_TEXT));
    }

    /// A page is read from storage: it needs no follower, a stream does.
    #[tokio::test(start_paused = true)]
    async fn pages_are_read_while_the_type_is_not_ready_and_streams_refused() {
        let storage = Scripted::new(1);
        let router = gateway(&storage, false).await;
        storage.refuse_open(TYPE, What::Outputs, 0, true);
        storage.fail_next(TYPE, What::Outputs, 0, 2);
        sleep(Duration::from_secs(6)).await;
        for (accept, status) in [("*/*", 200), ("text/event-stream", 503)] {
            let request = Request::get(format!("/v1/types/{TYPE}/agents/a/outputs"));
            let request = request.header("accept", accept).body(Body::empty());
            let answer = router.clone().oneshot(request.unwrap()).await.unwrap();
            assert_eq!(answer.status().as_u16(), status);
            let body = axum::body::to_bytes(answer.into_body(), 1_000)
                .await
                .unwrap();
            let not_ready = br#""code":"not_ready""#;
            let refused = body.windows(not_ready.len()).any(|part| part == not_ready);
            assert_eq!(refused, status == 503);
        }
    }

    /// Reading it to its end would never end.
    #[tokio::test(start_paused = true)]
    async fn body_over_the_limit_is_refused_before_it_is_read_whole() {
        let storage = Scripted::new(1);
        let router = gateway(&storage, false).await;
        for route in ["commands", "waits/w/reply", "erase", "regenerate"] {
            let endless = unfold((), |()| async {
                Some((
                    Ok::<_, std::io::Error>(Bytes::from_static(&[b'1'; 100])),
                    (),
                ))
            });
            let request = Request::post(format!("/v1/types/{TYPE}/agents/a/{route}"));
            let request = request.header(header::CONTENT_TYPE, "application/json");
            let request = request.body(Body::from_stream(endless)).unwrap();
            let answer = timeout(Duration::from_secs(1), router.clone().oneshot(request));
            let answer = answer.await.expect("it reads on").unwrap();
            assert_eq!(answer.status().as_u16(), 413, "{route}");
        }
        assert_eq!(storage.sends_asked(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_listing_hits_the_request_timeout() {
        let storage = Scripted::new(1);
        let router = gateway(&storage, false).await;
        storage.hold_reads(true);
        let request = Request::get(format!("/v1/types/{TYPE}/agents/a/journal"));
        let request = request.body(Body::empty()).unwrap();
        let asked = Instant::now();
        let answer = timeout(Duration::from_secs(60), router.oneshot(request));
        let answer = answer.await.expect("no timeout").unwrap();
        assert_eq!(asked.elapsed().as_secs(), 30);
        assert_eq!(answer.status().as_u16(), 503);
        let body = axum::body::to_bytes(answer.into_body(), 1_000).await;
        let body: serde_json::Value = serde_json::from_slice(&body.unwrap()).unwrap();
        let expected = ApiError::new(Code::StorageUnavailable).object();
        assert_eq!(body, serde_json::json!({"error": expected}));
        assert_eq!((storage.readers_made(), storage.readers_open()), (1, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn request_whose_client_disconnects_is_counted_as_disconnected() {
        let recorder = DebuggingRecorder::new();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let storage = Scripted::new(1);
        let router = gateway(&storage, false).await;
        let asked = router.oneshot(erase("?wait=processed"));
        assert!(timeout(Duration::from_secs(1), asked).await.is_err());
        let snapshot = recorder.snapshotter().snapshot().into_vec();
        let mut counted = snapshot
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "truso_gateway_requests_total");
        let (key, _, _, value) = counted.next().expect("not counted");
        assert_eq!(value, DebugValue::Counter(1));
        let labels: Vec<_> = key.key().labels().map(|l| (l.key(), l.value())).collect();
        let route = "/v1/types/{type}/agents/{id}/erase";
        assert_eq!(labels, [("route", route), ("status", "disconnected")]);
        assert!(counted.next().is_none());
    }
}
