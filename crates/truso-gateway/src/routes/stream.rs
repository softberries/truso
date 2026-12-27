//! Live outputs as server-sent events: of one agent, which can be resumed,
//! or of a whole type, which cannot.
//!
//! A stream holds its place among the open ones until its response is
//! dropped: when it has ended, when the client disconnects, or when the
//! client stops reading ([`crate::stall`]).

use std::sync::Arc;

use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, Uri, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Error, Router};
use futures_util::stream::unfold;

use super::{bad_request, parameters, refused};
use crate::auth::{Role, authorize};
use crate::error::{ApiError, Code};
use crate::hub::StreamItem;
use crate::json::Output;
use crate::server::AppState;

/// The request header with the id of the last event the client got.
const LAST_EVENT_ID: HeaderName = HeaderName::from_static("last-event-id");

pub(super) fn routes() -> Router<Arc<AppState>> {
    Router::new().route("/v1/types/{type}/outputs", get(of_type))
}

/// Whether an `Accept` header names `text/event-stream`; a wildcard does not.
pub(super) fn accepts_events(headers: &HeaderMap) -> bool {
    let values = headers.get_all(header::ACCEPT).iter();
    let ranges = values
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','));
    let mut essences = ranges.filter_map(|range| range.split(';').next());
    essences.any(|essence| essence.trim().eq_ignore_ascii_case("text/event-stream"))
}

/// The sequence number in the only `Last-Event-ID` header, if there is one.
fn last_event_id(headers: &HeaderMap) -> Result<Option<u64>, ApiError> {
    let mut ids = headers.get_all(LAST_EVENT_ID).iter();
    let Some(id) = ids.next() else {
        return Ok(None);
    };
    if ids.next().is_some() {
        return Err(ApiError::new(Code::BadRequest));
    }
    let id = id.to_str().map_err(bad_request)?;
    id.parse().map(Some).map_err(bad_request)
}

/// The stream of one agent, which the request may read.
pub(super) fn of_agent(
    state: &AppState,
    agent_type: &str,
    agent_id: &str,
    headers: &HeaderMap,
    uri: &Uri,
) -> Result<Response, ApiError> {
    let after_seq = last_event_id(headers)?;
    open(state, agent_type, Some(agent_id), after_seq, uri)
}

/// `GET /v1/types/{type}/outputs`. It has no event ids, so one to resume
/// after is refused: ignored, it would look as if nothing had been missed.
async fn of_type(
    State(state): State<Arc<AppState>>,
    path: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, ApiError> {
    let Path(agent_type) = path.map_err(bad_request)?;
    authorize(&state, &headers, Role::Read, &agent_type)?;
    if !accepts_events(&headers) || headers.contains_key(LAST_EVENT_ID) {
        return Err(ApiError::new(Code::BadRequest));
    }
    open(&state, &agent_type, None, None, &uri)
}

/// A stream takes no query parameters.
fn open(
    state: &AppState,
    agent_type: &str,
    agent_id: Option<&str>,
    after_seq: Option<u64>,
    uri: &Uri,
) -> Result<Response, ApiError> {
    if !parameters(uri)?.is_empty() {
        return Err(ApiError::new(Code::BadRequest));
    }
    let outputs = state.hub.subscribe(agent_type, agent_id, after_seq);
    let outputs = outputs.map_err(refused)?;
    let with_ids = agent_id.is_some();
    let hub = Arc::clone(&state.hub);
    let events = unfold((outputs, hub), move |(mut outputs, hub)| async move {
        let item = outputs.next().await?;
        // What is still queued would hold up the shutdown for as long as the
        // client takes to read it.
        if hub.is_stopped() {
            return None;
        }
        Some((event(&item, with_ids), (outputs, hub)))
    });
    let heartbeat = KeepAlive::new().interval(state.config.sse_heartbeat);
    Ok(Sse::new(events).keep_alive(heartbeat).into_response())
}

fn event(item: &StreamItem, with_id: bool) -> Result<Event, Error> {
    match item {
        StreamItem::Output(out) => {
            let event = Event::default().event("output");
            let event = if with_id {
                event.id(out.seq.to_string())
            } else {
                event
            };
            event.json_data(Output::new(out))
        }
        // Without an id: the client's last one stays, to page from.
        StreamItem::Gap => Ok(Event::default().event("gap").data("{}")),
    }
}
