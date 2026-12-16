//! A scripted HTTP server for tests: answers each request with the next
//! queued [`Reply`], or with a responder function once none is queued, and
//! records every request it receives. Stands in for an LLM provider's API,
//! so provider tests never call a real one.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::Response;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// The status of the answer to a request that finds no [`Reply`] queued.
const UNSCRIPTED: u16 = 599;

/// One answer of a [`ScriptedServer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    /// Status code, 100 to 999.
    pub status: u16,
    /// Headers, sent in order.
    pub headers: Vec<(String, String)>,
    /// The body, sent as is.
    pub body: String,
    /// How long the server waits, after the request has arrived, before it
    /// answers.
    pub delay: Duration,
}

impl Reply {
    /// An immediate answer with `status` and `body` as its JSON body, with
    /// the header `content-type: application/json`.
    pub fn json(status: u16, body: &Value) -> Reply {
        Reply {
            status,
            headers: vec![("content-type".to_owned(), "application/json".to_owned())],
            body: body.to_string(),
            delay: Duration::ZERO,
        }
    }
}

/// One request a [`ScriptedServer`] received.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordedRequest {
    /// The method, such as `POST`.
    pub method: String,
    /// The path, without the query string.
    pub path: String,
    /// Every header in the order received, names lowercased; a value that
    /// is not UTF-8 is read lossily.
    pub headers: Vec<(String, String)>,
    /// The body parsed as JSON: `null` if it is empty, a JSON string of the
    /// body (read lossily as UTF-8) if it is not JSON.
    pub body: Value,
}

impl RecordedRequest {
    /// The value of the first header named `name` (any case), if any.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// A function answering a request that finds no reply queued.
type Responder = Arc<dyn Fn(&RecordedRequest) -> Reply + Send + Sync>;

/// What the server holds, behind one lock.
#[derive(Default)]
struct Shared {
    replies: VecDeque<Reply>,
    requests: Vec<RecordedRequest>,
    responder: Option<Responder>,
}

type SharedState = Arc<Mutex<Shared>>;

/// A scripted HTTP/1.1 server for tests on `127.0.0.1`, on a port chosen by
/// the OS. Every request, whatever its method and path, is recorded and
/// answered with the next [`Reply`] pushed, in order, one per request; a
/// request that finds none queued is answered by the responder set with
/// [`ScriptedServer::respond_with`], or without one with status 599 and an
/// empty body. It stops when dropped.
pub struct ScriptedServer {
    addr: SocketAddr,
    shared: SharedState,
    task: JoinHandle<()>,
}

impl ScriptedServer {
    /// Starts the server on the current tokio runtime.
    ///
    /// # Panics
    ///
    /// If no port on `127.0.0.1` can be bound.
    pub async fn start() -> ScriptedServer {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the scripted server on 127.0.0.1");
        let addr = listener.local_addr().expect("scripted server address");
        let shared = SharedState::default();
        let router = Router::new()
            .fallback(answer)
            .with_state(Arc::clone(&shared));
        let task = tokio::spawn(async move {
            // Runs until the task is aborted; it never returns otherwise.
            let _ = axum::serve(listener, router).await;
        });
        ScriptedServer { addr, shared, task }
    }

    /// The server's base URL, `http://127.0.0.1:<port>`, with no trailing
    /// slash.
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Queues `reply` after the replies already queued.
    ///
    /// # Panics
    ///
    /// If its status is not between 100 and 999, or a header name or value
    /// is not valid in HTTP.
    pub fn push(&self, reply: Reply) {
        if let Err(e) = check(&reply) {
            panic!("{e}");
        }
        lock(&self.shared).replies.push_back(reply);
    }

    /// Answers every later request that finds no reply queued with
    /// `responder(&request)`, instead of status 599: for a fake whose answer
    /// depends on the request, such as an LLM asked for a text of a given
    /// size. Replies pushed with [`ScriptedServer::push`] still come first.
    /// A reply the responder makes with a status that is not between 100
    /// and 999, or a header that is not valid in HTTP, is answered with
    /// status 500 and the reason as a text body.
    pub fn respond_with(
        &self,
        responder: impl Fn(&RecordedRequest) -> Reply + Send + Sync + 'static,
    ) {
        lock(&self.shared).responder = Some(Arc::new(responder));
    }

    /// Every request received so far, in the order they arrived.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        lock(&self.shared).requests.clone()
    }
}

impl Drop for ScriptedServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn lock(shared: &SharedState) -> MutexGuard<'_, Shared> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Why `reply` cannot be sent, if it cannot: a status that is not between
/// 100 and 999, or a header name or value that is not valid in HTTP.
fn check(reply: &Reply) -> Result<(), String> {
    if StatusCode::from_u16(reply.status).is_err() {
        return Err(format!("{} is not an HTTP status code", reply.status));
    }
    for (name, value) in &reply.headers {
        if HeaderName::from_bytes(name.as_bytes()).is_err() {
            return Err(format!("{name:?} is not a header name"));
        }
        if HeaderValue::from_str(value).is_err() {
            return Err(format!("{value:?} is not a header value"));
        }
    }
    Ok(())
}

/// Records the request, then answers with the next reply, the responder's
/// reply, or 599.
async fn answer(
    State(shared): State<SharedState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&body).into_owned()))
    };
    let recorded = RecordedRequest {
        method: method.to_string(),
        path: uri.path().to_owned(),
        headers: headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect(),
        body,
    };
    let (reply, responder) = {
        let mut shared = lock(&shared);
        let reply = shared.replies.pop_front();
        let responder = shared.responder.clone();
        shared.requests.push(recorded.clone());
        (reply, responder)
    };
    let reply = match (reply, responder) {
        (Some(reply), _) => reply,
        // Called outside the lock: the responder may take its time.
        (None, Some(responder)) => {
            let reply = responder(&recorded);
            if let Err(e) = check(&reply) {
                let mut response = Response::new(Body::from(e));
                *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                return response;
            }
            reply
        }
        (None, None) => return status_only(UNSCRIPTED),
    };
    if !reply.delay.is_zero() {
        tokio::time::sleep(reply.delay).await;
    }
    let mut response = Response::new(Body::from(reply.body));
    *response.status_mut() = StatusCode::from_u16(reply.status).expect("checked by `check`");
    for (name, value) in reply.headers {
        let name = HeaderName::from_bytes(name.as_bytes()).expect("checked by `check`");
        let value = HeaderValue::from_str(&value).expect("checked by `check`");
        response.headers_mut().append(name, value);
    }
    response
}

fn status_only(code: u16) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::from_u16(code).expect("a valid status code");
    response
}
