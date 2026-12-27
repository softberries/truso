//! The routes below `/v1`.

use std::sync::Arc;

use axum::Router;
use axum::extract::rejection::RawPathParamsRejection;
use axum::extract::{MatchedPath, Query, RawPathParams, Request, State};
use axum::http::{Method, Uri};
use axum::middleware::{Next, from_fn};
use axum::response::{IntoResponse, Response};
use tracing::field::{Value, display};

use crate::auth::identify;
use crate::error::{ApiError, Code};
use crate::hub::WaitError;
use crate::server::AppState;

mod read;
mod send;
mod stream;

use send::Write;

/// Every route below `/v1`. The router puts [`log_writes`] around them.
pub(crate) fn v1() -> Router<Arc<AppState>> {
    Router::new()
        .merge(send::routes())
        .merge(read::routes())
        .merge(stream::routes())
        .layer(from_fn(refuse_truso_headers))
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
            None => &display("disconnected"),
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

    use axum::body::Body;
    use tokio::time::{sleep, timeout};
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
}
