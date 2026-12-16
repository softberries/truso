//! An HTTP tool server for tests: speaks the wire protocol of
//! `truso_effects::HttpTool` and logs every call it executes.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{CONTENT_TYPE, LOCATION};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// One call the server executed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invocation {
    /// Name of the tool called.
    pub tool: String,
    /// The call's `Truso-Call-Id` header, percent-decoded.
    pub call_id: String,
    /// The call's `Idempotency-Key` header, percent-decoded.
    pub idempotency_key: String,
}

/// How the server answers calls to one tool, set with
/// [`ToolServer::respond`]. Every behaviour but `Status(429)` executes the
/// call first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Behaviour {
    /// Answer `200` with the call's result. The default.
    Ok,
    /// Answer with this status code and the text body
    /// `tool server answered <code>`; for a `3xx` code also a `Location`
    /// header naming the tool's own URL, for `204` no body. `429` does not
    /// execute the call.
    Status(u16),
    /// Never answer.
    Hang,
    /// Answer `200` with the call's result after this many milliseconds.
    DelayMs(u64),
    /// Answer `200` with a JSON string of this many bytes of `x` (the body
    /// is two bytes longer, for the quotes), which is the call's result.
    Big(usize),
}

/// What the server knows, behind one lock so the log and the results move
/// together.
#[derive(Default)]
struct Shared {
    invocations: Vec<Invocation>,
    /// Result of every executed call, by tool and idempotency key.
    results: HashMap<(String, String), Value>,
    behaviours: HashMap<String, Behaviour>,
}

type SharedState = Arc<Mutex<Shared>>;

/// An HTTP tool server for tests, serving on `127.0.0.1` on a port chosen
/// by the OS, so other processes on the machine can call it too. It stops
/// when dropped.
///
/// It executes a call (logs an [`Invocation`] and remembers
/// `{"echo": <arguments>, "call_id": <Truso-Call-Id>}` as its result, or
/// for [`Behaviour::Big`] the big string)
/// unless the tool's [`Behaviour`] is `Status(429)`. A call repeating an
/// `Idempotency-Key` already seen for the tool gets the remembered result
/// and is logged again. Its status endpoint reports
/// `{"status":"done","result":…}` for a call id it has a result for, else
/// `{"status":"not_done"}`.
///
/// The `Idempotency-Key` and `Truso-Call-Id` headers are percent-decoded
/// (the wire protocol of `HttpTool`); [`Invocation`] holds the decoded ids.
/// A request without either header, with one that does not decode to
/// UTF-8, or whose body is not JSON, is answered `400` and not executed.
pub struct ToolServer {
    addr: SocketAddr,
    shared: SharedState,
    task: JoinHandle<()>,
}

impl ToolServer {
    /// Starts the server on the current tokio runtime.
    ///
    /// # Panics
    ///
    /// If no port on `127.0.0.1` can be bound.
    pub async fn start() -> ToolServer {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the tool server on 127.0.0.1");
        let addr = listener.local_addr().expect("tool server address");
        let shared = SharedState::default();
        let router = Router::new()
            .route("/tools/{tool}", post(call))
            .route("/tools/{tool}/status", get(status))
            .with_state(Arc::clone(&shared));
        let task = tokio::spawn(async move {
            // Runs until the task is aborted; it never returns otherwise.
            let _ = axum::serve(listener, router).await;
        });
        ToolServer { addr, shared, task }
    }

    /// The URL calls to `tool` are posted to. `tool` is used as one path
    /// segment as is.
    pub fn url(&self, tool: &str) -> String {
        format!("http://{}/tools/{tool}", self.addr)
    }

    /// The status URL of `tool`.
    pub fn status_url(&self, tool: &str) -> String {
        format!("{}/status", self.url(tool))
    }

    /// Every call the server executed, in the order it executed them.
    pub fn invocations(&self) -> Vec<Invocation> {
        lock(&self.shared).invocations.clone()
    }

    /// Sets how later calls to `tool` are answered.
    ///
    /// # Panics
    ///
    /// If `behaviour` is a `Status` whose code is not between 100 and 999.
    pub fn respond(&self, tool: &str, behaviour: Behaviour) {
        if let Behaviour::Status(code) = behaviour {
            assert!(
                StatusCode::from_u16(code).is_ok(),
                "{code} is not an HTTP status code"
            );
        }
        lock(&self.shared)
            .behaviours
            .insert(tool.to_owned(), behaviour);
    }
}

impl Drop for ToolServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn lock(shared: &SharedState) -> MutexGuard<'_, Shared> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// `POST /tools/{tool}`: executes the call unless the behaviour is
/// `Status(429)`, then answers as the behaviour says.
async fn call(
    State(shared): State<SharedState>,
    Path(tool): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // `HttpTool` sends ids percent-encoded; the log holds them decoded.
    let header = |name: &str| {
        let value = headers.get(name)?.to_str().ok()?;
        percent_decode_str(value)
            .decode_utf8()
            .ok()
            .map(|id| id.into_owned())
    };
    let (Some(idempotency_key), Some(call_id)) =
        (header("idempotency-key"), header("truso-call-id"))
    else {
        return text(
            StatusCode::BAD_REQUEST,
            "missing Idempotency-Key or Truso-Call-Id",
        );
    };
    let Ok(args) = serde_json::from_slice::<Value>(&body) else {
        return text(StatusCode::BAD_REQUEST, "body is not JSON");
    };
    let (behaviour, result) = {
        let mut shared = lock(&shared);
        let behaviour = shared
            .behaviours
            .get(&tool)
            .copied()
            .unwrap_or(Behaviour::Ok);
        if behaviour == Behaviour::Status(429) {
            return answered(&tool, StatusCode::TOO_MANY_REQUESTS);
        }
        shared.invocations.push(Invocation {
            tool: tool.clone(),
            call_id: call_id.clone(),
            idempotency_key: idempotency_key.clone(),
        });
        let result = shared
            .results
            .entry((tool.clone(), idempotency_key))
            .or_insert_with(|| match behaviour {
                Behaviour::Big(n) => Value::String("x".repeat(n)),
                _ => json!({"echo": args, "call_id": call_id}),
            })
            .clone();
        (behaviour, result)
    };
    match behaviour {
        Behaviour::Ok | Behaviour::Big(_) => json_ok(&result),
        Behaviour::Status(code) => {
            let code = StatusCode::from_u16(code).expect("checked by respond");
            answered(&tool, code)
        }
        Behaviour::Hang => std::future::pending().await,
        Behaviour::DelayMs(ms) => {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            json_ok(&result)
        }
    }
}

/// `GET /tools/{tool}/status?call_id=…`.
async fn status(
    State(shared): State<SharedState>,
    Path(tool): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(call_id) = query.get("call_id") else {
        return text(StatusCode::BAD_REQUEST, "missing call_id");
    };
    let result = lock(&shared).results.get(&(tool, call_id.clone())).cloned();
    match result {
        Some(result) => json_ok(&json!({"status": "done", "result": result})),
        None => json_ok(&json!({"status": "not_done"})),
    }
}

/// The answer of a `Status(code)` behaviour.
fn answered(tool: &str, code: StatusCode) -> Response {
    if code == StatusCode::NO_CONTENT {
        return code.into_response();
    }
    let mut response = text(code, &format!("tool server answered {}", code.as_u16()));
    if code.is_redirection()
        && let Ok(location) = format!("/tools/{tool}").parse()
    {
        response.headers_mut().insert(LOCATION, location);
    }
    response
}

fn text(code: StatusCode, body: &str) -> Response {
    (code, body.to_owned()).into_response()
}

fn json_ok(value: &Value) -> Response {
    (
        StatusCode::OK,
        [(CONTENT_TYPE, "application/json")],
        value.to_string(),
    )
        .into_response()
}
