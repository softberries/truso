//! The routes below `/v1`.

use std::sync::Arc;

use axum::Router;
use axum::extract::rejection::RawPathParamsRejection;
use axum::extract::{MatchedPath, RawPathParams, Request, State};
use axum::http::Method;
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};

use crate::auth::identify;
use crate::error::{ApiError, Code};
use crate::server::AppState;

mod send;

use send::Write;

/// Every route below `/v1`.
pub(crate) fn v1(state: &Arc<AppState>) -> Router<Arc<AppState>> {
    Router::new()
        .merge(send::routes())
        .layer(from_fn(refuse_truso_headers))
        // Around the layer above: what that refuses is logged too.
        .layer(from_fn_with_state(Arc::clone(state), log_writes))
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

/// Logs each request to a [`Write`] route once it is answered: who asked, in
/// which role, for which type, where, and the status. Never an id or a
/// query. `-` stands for the name of an unknown token and for a type that is
/// not served, which is the client's text.
async fn log_writes(
    State(state): State<Arc<AppState>>,
    route: MatchedPath,
    params: Result<RawPathParams, RawPathParamsRejection>,
    request: Request,
    next: Next,
) -> Response {
    let write = Write::of(route.as_str()).filter(|_| request.method() == Method::POST);
    let Some(write) = write else {
        return next.run(request).await;
    };
    let caller = identify(&state, request.headers());
    let response = next.run(request).await;
    let agent_type = params.iter().flatten().find(|(name, _)| *name == "type");
    let agent_type = agent_type
        .map(|(_, value)| value)
        .filter(|value| state.config.types.iter().any(|t| t == value));
    tracing::info!(
        token = caller.as_ref().map_or("-", |caller| &caller.name),
        role = write.role().as_str(),
        agent_type = agent_type.unwrap_or("-"),
        route = write.route(),
        status = response.status().as_u16(),
        "write request"
    );
    response
}
