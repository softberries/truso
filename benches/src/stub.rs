//! The stub that stands in for an LLM provider and for a tool with a side
//! effect, with a ledger of what reached it. A benchmark reads the ledger to
//! count repeated calls and repeated side effects.
//!
//! | Route | Behaviour |
//! |---|---|
//! | `POST /v1/chat/completions` | OpenAI-compatible. The last user message is `bench <marker> <position>`; after the delay the answer's content is `ok <marker> <position>`. |
//! | `POST /tool/charge` | Body `{"marker": "<m>"}`. With an `Idempotency-Key` the first request of a key carries out the effect and a repeat answers the stored result; without one every request carries it out. |
//! | `GET /ledger` | The [`Ledger`]. |
//! | `POST /reset` | Empties the ledger and forgets the keys. |
//! | `GET /healthz` | `200`. |
//!
//! A request is counted when it arrives, so one whose caller dies during the
//! delay is in the ledger. A body that cannot be read, or an empty or
//! non-ASCII `Idempotency-Key`, is `400` and changes nothing. Nothing is
//! logged.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// What reached the stub since its start or its last reset.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct Ledger {
    /// LLM requests by `"<marker> <position>"`.
    pub llm: BTreeMap<String, u64>,
    /// Tool requests by marker.
    pub tool_requests: BTreeMap<String, u64>,
    /// Effects the tool carried out, by marker.
    pub tool_effects: BTreeMap<String, u64>,
}

#[derive(Default)]
struct Memory {
    ledger: Ledger,
    /// The tool's answers by idempotency key.
    answers: HashMap<String, Value>,
}

#[derive(Clone)]
struct Stub {
    memory: Arc<Mutex<Memory>>,
    llm_delay: Duration,
}

impl Stub {
    fn memory(&self) -> MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Serves the stub on `listener`, each LLM answer sent `llm_delay` after its
/// request. It runs until the future is dropped.
///
/// # Errors
///
/// If the server fails.
pub fn serve(
    listener: TcpListener,
    llm_delay: Duration,
) -> impl Future<Output = anyhow::Result<()>> {
    let stub = Stub {
        memory: Arc::default(),
        llm_delay,
    };
    let router = Router::new()
        .route("/v1/chat/completions", post(completions))
        .route("/tool/charge", post(charge))
        .route("/ledger", get(ledger))
        .route("/reset", post(reset))
        .route("/healthz", get(|| async { StatusCode::OK }))
        .with_state(stub);
    async move { Ok(axum::serve(listener, router).await?) }
}

fn refused() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error": "unreadable request"})),
    )
        .into_response()
}

/// The model, the marker and the position of a completion request.
fn completion_request(body: &[u8]) -> Option<(String, String, String)> {
    let request: Value = serde_json::from_slice(body).ok()?;
    let model = request["model"].as_str()?.to_owned();
    let text = request["messages"]
        .as_array()?
        .iter()
        .rfind(|message| message["role"] == "user")?["content"]
        .as_str()?;
    match text.split_whitespace().collect::<Vec<_>>()[..] {
        ["bench", marker, position] => Some((model, marker.to_owned(), position.to_owned())),
        _ => None,
    }
}

async fn completions(State(stub): State<Stub>, body: Bytes) -> Response {
    let Some((model, marker, position)) = completion_request(&body) else {
        return refused();
    };
    let request = format!("{marker} {position}");
    let content = format!("ok {request}");
    *stub.memory().ledger.llm.entry(request).or_default() += 1;
    // Even a sleep of zero waits for the next timer tick, about 1 ms.
    if !stub.llm_delay.is_zero() {
        tokio::time::sleep(stub.llm_delay).await;
    }
    Json(json!({
        "id": "chatcmpl-bench",
        "object": "chat.completion",
        "created": 0,
        "model": model,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": content},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }))
    .into_response()
}

async fn charge(State(stub): State<Stub>, headers: HeaderMap, body: Bytes) -> Response {
    let body: Value = serde_json::from_slice(&body).unwrap_or_default();
    let Some(marker) = body["marker"].as_str().filter(|marker| !marker.is_empty()) else {
        return refused();
    };
    // The key is kept as sent: a repeat is encoded the same way.
    let key = match headers
        .get("Idempotency-Key")
        .map(|key| key.to_str())
        .transpose()
    {
        // An empty key would deduplicate unrelated requests with each other.
        Ok(Some("")) | Err(_) => return refused(),
        Ok(key) => key,
    };
    // One lock over the look-up and the effect, so that of concurrent
    // requests with one key exactly one carries it out.
    let mut memory = stub.memory();
    *memory
        .ledger
        .tool_requests
        .entry(marker.to_owned())
        .or_default() += 1;
    if let Some(answer) = key.and_then(|key| memory.answers.get(key)) {
        return Json(answer).into_response();
    }
    let effects = memory
        .ledger
        .tool_effects
        .entry(marker.to_owned())
        .or_default();
    *effects += 1;
    let answer = json!({"marker": marker, "charge": *effects});
    if let Some(key) = key {
        memory.answers.insert(key.to_owned(), answer.clone());
    }
    Json(answer).into_response()
}

async fn ledger(State(stub): State<Stub>) -> Json<Ledger> {
    Json(stub.memory().ledger.clone())
}

async fn reset(State(stub): State<Stub>) -> StatusCode {
    *stub.memory() = Memory::default();
    StatusCode::OK
}
