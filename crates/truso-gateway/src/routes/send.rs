//! The routes that store a command: a client's, a human's reply, an erase
//! and a regenerate order. Each can wait for what became of it.
//!
//! What can refuse a request does so before the command is stored. Once it
//! is, the answer says so: a wait without a result is 202 `pending`.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::PathRejection;
use axum::extract::{FromRequest, Path, Request, State};
use axum::http::{HeaderMap, HeaderName, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodFilter, MethodRouter, on};
use serde::Serialize;
use serde_json::Value;
use tokio::time::{Instant, timeout};
use truso_core::{Codec, JsonCodec, RejectReason, check_command_id};
use truso_storage::{OutputMessage, check_agent_id, headers};

use super::{bad_request, parameters, refused};
use crate::auth::{Role, authorize};
use crate::config::GatewayConfig;
use crate::error::{ApiError, Code};
use crate::hub::Outcome;
use crate::json::Output;
use crate::server::AppState;

/// The request header with the command id the client chose.
const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");

/// Counter, by `outcome`: how the waits for a stored command ended.
const WAIT_OUTCOMES: &str = "truso_gateway_wait_outcomes_total";

/// A route of this module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Write {
    Command,
    Reply,
    Erase,
    Regenerate,
}

impl Write {
    const ALL: [Write; 4] = [
        Write::Command,
        Write::Reply,
        Write::Erase,
        Write::Regenerate,
    ];

    pub(super) const fn route(self) -> &'static str {
        match self {
            Write::Command => "/v1/types/{type}/agents/{id}/commands",
            Write::Reply => "/v1/types/{type}/agents/{id}/waits/{wait_id}/reply",
            Write::Erase => "/v1/types/{type}/agents/{id}/erase",
            Write::Regenerate => "/v1/types/{type}/agents/{id}/regenerate",
        }
    }

    /// The one with the route template `route`.
    pub(super) fn of(route: &str) -> Option<Write> {
        Write::ALL.into_iter().find(|write| write.route() == route)
    }

    /// The role it takes.
    pub(super) fn role(self) -> Role {
        match self {
            Write::Command => Role::Send,
            Write::Reply => Role::Reply,
            Write::Erase => Role::Erase,
            Write::Regenerate => Role::Admin,
        }
    }

    /// Whether an output of the agent can be an answer to it. An erased agent
    /// puts out nothing more, and a regeneration no output: the agent's next
    /// one would have another cause.
    fn has_output(self) -> bool {
        matches!(self, Write::Command | Write::Reply)
    }
}

/// What answers `method` on the route of `write`.
pub(super) fn handler(write: Write, method: MethodFilter) -> MethodRouter<Arc<AppState>> {
    match write {
        Write::Command => on(method, command),
        Write::Reply => on(method, reply),
        Write::Erase => on(method, erase),
        Write::Regenerate => on(method, regenerate),
    }
}

/// Whether the request asks to wait for what becomes of its command. One to a
/// route without waits is refused at once for the parameter.
pub(super) fn waits(uri: &Uri) -> bool {
    parameters(uri).is_ok_and(|all| {
        let mut all = all.iter();
        all.any(|(name, value)| name == "wait" && value != "stored")
    })
}

/// `POST …/commands`: the headers are those of `truso send`, for an octet
/// stream of `truso send --raw`, and the codec of a JSON body.
async fn command(
    State(state): State<Arc<AppState>>,
    path: Result<Path<(String, String)>, PathRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Path((agent_type, agent_id)) = path.map_err(bad_request)?;
    let to = Target::new(&state, Write::Command, agent_type, agent_id, &request)?;
    let query = Params::parse(request.uri(), &state.config, to.write)?;
    let key = idempotency_key(request.headers())?;
    let json = match media_type(request.headers()).as_deref() {
        Some("application/json") => true,
        Some("application/octet-stream") => false,
        _ => return Err(ApiError::new(Code::BadRequest)),
    };
    let body = read_body(request).await?;
    let mut set = Vec::new();
    if json {
        check_json(&body)?;
        set.push((headers::CODEC, JsonCodec::NAME));
    }
    set.extend(key.as_deref().map(|key| (headers::COMMAND_ID, key)));
    send_and_wait(&state, &to, &query, &body, &set).await
}

/// `POST …/waits/{wait_id}/reply`: the headers are those of `truso reply`.
async fn reply(
    State(state): State<Arc<AppState>>,
    path: Result<Path<(String, String, String)>, PathRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Path((agent_type, agent_id, wait_id)) = path.map_err(bad_request)?;
    let to = Target::new(&state, Write::Reply, agent_type, agent_id, &request)?;
    let query = Params::parse(request.uri(), &state.config, to.write)?;
    let key = idempotency_key(request.headers())?;
    if media_type(request.headers()).as_deref() != Some("application/json") {
        return Err(ApiError::new(Code::BadRequest));
    }
    let body = read_body(request).await?;
    check_json(&body)?;
    let mut set = vec![
        (headers::KIND, headers::KIND_HUMAN_INPUT),
        (headers::WAIT_ID, wait_id.as_str()),
    ];
    set.extend(key.as_deref().map(|key| (headers::COMMAND_ID, key)));
    send_and_wait(&state, &to, &query, &body, &set).await
}

/// `POST …/erase`: the headers are those of `truso erase`.
async fn erase(
    State(state): State<Arc<AppState>>,
    path: Result<Path<(String, String)>, PathRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Path((agent_type, agent_id)) = path.map_err(bad_request)?;
    let to = Target::new(&state, Write::Erase, agent_type, agent_id, &request)?;
    let query = Params::parse(request.uri(), &state.config, to.write)?;
    check_control(request).await?;
    let set = [(headers::CONTROL, headers::CONTROL_ERASE)];
    send_and_wait(&state, &to, &query, &[], &set).await
}

/// `POST …/regenerate`: the headers are those of `truso regenerate`.
async fn regenerate(
    State(state): State<Arc<AppState>>,
    path: Result<Path<(String, String)>, PathRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Path((agent_type, agent_id)) = path.map_err(bad_request)?;
    let to = Target::new(&state, Write::Regenerate, agent_type, agent_id, &request)?;
    let query = Params::parse(request.uri(), &state.config, to.write)?;
    check_control(request).await?;
    let mut set = vec![(headers::CONTROL, headers::CONTROL_REGENERATE)];
    let generator = query.generator.as_deref();
    set.extend(generator.map(|name| (headers::GENERATOR, name)));
    send_and_wait(&state, &to, &query, &[], &set).await
}

/// The agent a request writes to, which its token allows.
struct Target {
    write: Write,
    agent_type: String,
    agent_id: String,
}

impl Target {
    fn new(
        state: &AppState,
        write: Write,
        agent_type: String,
        agent_id: String,
        request: &Request,
    ) -> Result<Target, ApiError> {
        authorize(state, request.headers(), write.role(), &agent_type)?;
        check_agent_id(&agent_id).map_err(bad_request)?;
        Ok(Target {
            write,
            agent_type,
            agent_id,
        })
    }
}

/// What a request waits for before it is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Until {
    /// The command is stored.
    Stored,
    /// The agent has decided on it.
    Processed,
    /// The agent has put something out after it.
    Output,
}

/// The query parameters.
#[derive(Debug, PartialEq)]
struct Params {
    until: Until,
    timeout: Duration,
    /// The summariser to regenerate with.
    generator: Option<String>,
}

impl Params {
    /// Fails with `bad_request` on a parameter the route does not have, one
    /// given twice, and a value it may not have.
    fn parse(uri: &Uri, config: &GatewayConfig, write: Write) -> Result<Params, ApiError> {
        let (mut until, mut timeout, mut generator) = (None, None, None);
        for (name, value) in parameters(uri)? {
            let repeated = match name.as_str() {
                "wait" => {
                    let known = match value.as_str() {
                        "stored" => Until::Stored,
                        "processed" => Until::Processed,
                        "output" => Until::Output,
                        _ => return Err(ApiError::new(Code::BadRequest)),
                    };
                    until.replace(known).is_some()
                }
                "timeout_ms" => {
                    let ms = value.parse().map_err(bad_request)?;
                    let asked = Duration::from_millis(ms);
                    if asked.is_zero() || asked > config.max_wait_timeout {
                        return Err(ApiError::new(Code::BadRequest));
                    }
                    timeout.replace(asked).is_some()
                }
                // An empty name would stand for the default one.
                "generator" if write == Write::Regenerate && !value.is_empty() => {
                    generator.replace(value).is_some()
                }
                _ => return Err(ApiError::new(Code::BadRequest)),
            };
            if repeated {
                return Err(ApiError::new(Code::BadRequest));
            }
        }
        Ok(Params {
            until: until.unwrap_or(Until::Stored),
            timeout: timeout.unwrap_or(config.wait_timeout),
            generator,
        })
    }
}

/// The command id of an `Idempotency-Key` header: one the runtime takes, in
/// visible ASCII and spaces.
fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let mut keys = headers.get_all(IDEMPOTENCY_KEY).iter();
    let Some(key) = keys.next() else {
        return Ok(None);
    };
    if keys.next().is_some() {
        return Err(ApiError::new(Code::BadRequest));
    }
    let key = key.to_str().map_err(bad_request)?;
    check_command_id(key).map_err(bad_request)?;
    Ok(Some(key.to_owned()))
}

/// The media type of the only `Content-Type` header, in lower case, without
/// its parameters.
fn media_type(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    let essence = value.split(';').next()?;
    Some(essence.trim().to_ascii_lowercase())
}

/// The request's body, up to the limit the router sets.
async fn read_body(request: Request) -> Result<Bytes, ApiError> {
    Bytes::from_request(request, &()).await.map_err(|e| {
        ApiError::new(match e.status() {
            StatusCode::PAYLOAD_TOO_LARGE => Code::PayloadTooLarge,
            _ => Code::BadRequest,
        })
    })
}

fn check_json(body: &[u8]) -> Result<(), ApiError> {
    let parsed = serde_json::from_slice::<Value>(body);
    parsed.map(drop).map_err(bad_request)
}

/// Refuses a command id and a body, which a control order has neither of:
/// ignored, they would look as if they counted.
async fn check_control(request: Request) -> Result<(), ApiError> {
    if request.headers().contains_key(IDEMPOTENCY_KEY) || !read_body(request).await?.is_empty() {
        return Err(ApiError::new(Code::BadRequest));
    }
    Ok(())
}

/// The body of an answer about a stored command.
#[derive(Serialize)]
struct Answer<'a> {
    status: &'static str,
    /// Where the command is stored.
    partition: i32,
    offset: i64,
    /// Of the command's first journal record, if it was accepted.
    #[serde(skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<Output<'a>>,
    /// Why it was rejected.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Value>,
}

/// Stores the command and answers once `query` says. The place among the
/// open waits is taken first, so a request that may not wait stores nothing.
///
/// Storing is given the request timeout, whatever is waited for after it: a
/// backend that is away must not keep the place. The command may be stored all
/// the same.
async fn send_and_wait(
    state: &AppState,
    to: &Target,
    query: &Params,
    payload: &[u8],
    headers: &[(&str, &str)],
) -> Result<Response, ApiError> {
    // The time the store takes counts too.
    let deadline = Instant::now() + query.timeout;
    let agent_id = to.agent_id.as_str();
    // `authorize` found the type among the served ones.
    let sink = state.sinks.get(&to.agent_type);
    let sink = sink.ok_or(ApiError::new(Code::NotFound))?;
    let waiting = match query.until {
        Until::Stored => None,
        Until::Processed | Until::Output => Some(state.hub.reserve(&to.agent_type)),
    };
    let waiting = waiting.transpose().map_err(refused)?;
    let sent = timeout(
        state.config.request_timeout,
        sink.send(agent_id, payload, headers),
    );
    let sent = sent.await;
    let sent = sent.map_err(|_| ApiError::new(Code::StorageUnavailable))?;
    let (partition, offset) = sent.map_err(|e| ApiError::of_storage(&e))?;

    // Stored: from here on no answer is an error of the gateway's.
    let answer = |status, seq| Answer {
        status,
        partition,
        offset,
        seq,
        output: None,
        reason: None,
        error: None,
    };
    let reply = |code, body: Answer<'_>| Ok((code, Json(body)).into_response());
    let Some(mut waiting) = waiting else {
        return reply(StatusCode::ACCEPTED, answer("stored", None));
    };
    let reply = |code, body: Answer<'_>| {
        metrics::counter!(WAIT_OUTCOMES, "outcome" => body.status).increment(1);
        reply(code, body)
    };
    let outcome = waiting.outcome(agent_id, partition, offset, deadline).await;
    let seq = match outcome {
        Ok(Outcome::Accepted { seq }) => seq,
        Ok(Outcome::Duplicate) => return reply(StatusCode::OK, answer("duplicate", None)),
        Ok(Outcome::Rejected { reason }) => {
            let closed = to.write == Write::Reply && reason == RejectReason::WaitNotOpen.as_str();
            let error = ApiError::new(if closed {
                Code::WaitNotOpen
            } else {
                Code::Rejected
            });
            let body = Answer {
                reason: Some(&reason),
                error: Some(error.object()),
                ..answer("rejected", None)
            };
            return reply(error.status(), body);
        }
        Err(_) => return reply(StatusCode::ACCEPTED, answer("pending", None)),
    };
    let mut output: Option<OutputMessage> = None;
    if query.until == Until::Output && to.write.has_output() {
        let next = waiting.output_after(agent_id, partition, seq, deadline);
        match next.await {
            Ok(next) => output = Some(next),
            Err(_) => return reply(StatusCode::ACCEPTED, answer("pending", Some(seq))),
        }
    }
    let body = Answer {
        output: output.as_ref().map(Output::new),
        ..answer("accepted", Some(seq))
    };
    reply(StatusCode::OK, body)
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::{Body, to_bytes};
    use serde_json::json;
    use tokio::task::JoinHandle;
    use tokio::time::sleep;
    use tower::ServiceExt;
    use truso_core::Kind;
    use truso_storage::{Storage, StorageError};

    use super::*;
    use crate::hub::Hub;
    use crate::server::router;
    use crate::testing::{BACKEND_TEXT, Scripted, What, record};

    const TYPE: &str = "counter";

    /// A gateway without tokens over a scripted storage of one partition.
    struct Gateway {
        storage: Arc<Scripted>,
        hub: Arc<Hub>,
        router: Router,
    }

    async fn gateway(config: GatewayConfig) -> Gateway {
        let config = GatewayConfig {
            types: vec![TYPE.to_owned()],
            ..config
        };
        let storage = Scripted::new(1);
        let shared: Arc<dyn Storage> = Arc::clone(&storage) as _;
        let hub = Hub::start(Arc::clone(&shared), &config).await.unwrap();
        until(|| hub.all_ready()).await;
        let state = AppState::new(shared, config, Arc::clone(&hub)).unwrap();
        let router = router(Arc::new(state));
        Gateway {
            storage,
            hub,
            router,
        }
    }

    async fn until(done: impl Fn() -> bool) {
        let waited = timeout(Duration::from_secs(20), async {
            while !done() {
                sleep(Duration::from_millis(1)).await;
            }
        });
        waited.await.expect("it did not happen");
    }

    impl Gateway {
        /// Sends agent `a` a command, in a task of its own: the status, the
        /// `Retry-After` header and the body.
        fn send(&self, query: &str) -> JoinHandle<(u16, Option<String>, Value)> {
            let uri = format!("/v1/types/{TYPE}/agents/a/commands?{query}");
            let request = Request::post(uri)
                .header("content-type", "application/json")
                .body(Body::from("1"))
                .unwrap();
            let router = self.router.clone();
            tokio::spawn(async move {
                let response = router.oneshot(request).await.unwrap();
                let status = response.status().as_u16();
                let retry = response.headers().get(header::RETRY_AFTER);
                let retry = retry.map(|value| value.to_str().unwrap().to_owned());
                let body = to_bytes(response.into_body(), 4_096).await.unwrap();
                (status, retry, serde_json::from_slice(&body).unwrap())
            })
        }

        fn command_decided(&self, offset: i64, seq: u64) {
            let decision = record("a", seq, Kind::InputReceived, (0, offset));
            self.storage.journal(TYPE, 0, decision);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_that_is_refused_sends_nothing() {
        let gw = gateway(GatewayConfig {
            max_waits: 1,
            ..GatewayConfig::default()
        })
        .await;
        let open = gw.send("wait=processed");
        until(|| gw.storage.sent().len() == 1).await;
        for query in ["wait=processed", "wait=output"] {
            let (status, retry, body) = gw.send(query).await.unwrap();
            assert_eq!((status, retry.as_deref()), (503, Some("1")));
            assert_eq!(body["error"]["code"], "overloaded");
        }
        // Nothing to wait for: no place is needed.
        assert_eq!(gw.send("wait=stored").await.unwrap().0, 202);
        assert_eq!(gw.storage.sends_asked(), 2);
        gw.command_decided(0, 5);
        let (status, _, body) = open.await.unwrap();
        let accepted = json!({"status": "accepted", "partition": 0, "offset": 0, "seq": 5});
        assert_eq!((status, body), (200, accepted));

        gw.storage.refuse_open(TYPE, What::Outputs, 0, true);
        gw.storage.fail_next(TYPE, What::Outputs, 0, 2);
        until(|| !gw.hub.ready(TYPE)).await;
        let (status, retry, body) = gw.send("wait=processed").await.unwrap();
        assert_eq!((status, retry), (503, None));
        assert_eq!(body["error"]["code"], "not_ready");
        assert_eq!(gw.storage.sends_asked(), 2);
        assert_eq!(gw.send("").await.unwrap().0, 202);
        assert_eq!(gw.storage.sends_asked(), 3);
    }

    /// But that storage is unavailable, once the time to store it is up:
    /// whatever the request waits for, and however long.
    #[tokio::test(start_paused = true)]
    async fn nothing_is_answered_before_storage_has_the_command() {
        let gw = gateway(GatewayConfig {
            max_waits: 2,
            ..GatewayConfig::default()
        })
        .await;
        gw.storage.hold_sends(true);
        let asked = Instant::now();
        let queries = [
            "",
            "wait=stored&timeout_ms=1000",
            "wait=processed&timeout_ms=1000",
            "wait=output&timeout_ms=120000",
        ];
        let answers = queries.map(|query| gw.send(query));
        until(|| gw.storage.sends_asked() == 4).await;
        assert!(gw.hub.reserve(TYPE).is_err());
        for answer in answers {
            let answer = timeout(Duration::from_secs(60), answer).await;
            let (status, _, body) = answer.expect("no timeout").unwrap();
            assert_eq!(asked.elapsed().as_secs(), 30);
            assert_eq!(status, 503);
            assert_eq!(body["error"]["code"], "storage_unavailable");
        }
        // The places of those that waited are free again.
        let places = [gw.hub.reserve(TYPE), gw.hub.reserve(TYPE)];
        assert!(places.iter().all(Result::is_ok));
        drop(places);
        assert!(gw.storage.sent().is_empty());

        // Its own timeout does not cut the store short.
        let waiting = gw.send("wait=processed&timeout_ms=1000");
        sleep(Duration::from_secs(20)).await;
        assert!(!waiting.is_finished());
        gw.storage.hold_sends(false);
        let (status, _, body) = waiting.await.unwrap();
        assert_eq!((status, &body["status"]), (202, &json!("pending")));
    }

    /// The client is gone: neither its place nor its send is left behind.
    #[tokio::test(start_paused = true)]
    async fn dropped_request_frees_its_place() {
        let gw = gateway(GatewayConfig {
            max_waits: 1,
            ..GatewayConfig::default()
        })
        .await;
        gw.storage.hold_sends(true);
        let sending = gw.send("wait=processed");
        until(|| gw.storage.sends_asked() == 1).await;
        assert!(gw.hub.reserve(TYPE).is_err());
        sending.abort();
        assert!(sending.await.unwrap_err().is_cancelled());
        assert!(gw.hub.reserve(TYPE).is_ok());
        gw.storage.hold_sends(false);
        sleep(Duration::from_secs(1)).await;
        assert!(gw.storage.sent().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn failed_send_is_an_error_without_backend_text() {
        type MakeError = fn() -> StorageError;
        let cases: [(MakeError, u16, &str); 3] = [
            (
                || StorageError::Abortable(BACKEND_TEXT.to_owned()),
                503,
                "storage_unavailable",
            ),
            (
                || StorageError::Fatal(BACKEND_TEXT.to_owned()),
                500,
                "storage_error",
            ),
            (|| StorageError::RecordTooLarge, 413, "payload_too_large"),
        ];
        let gw = gateway(GatewayConfig {
            max_waits: 1,
            ..GatewayConfig::default()
        })
        .await;
        for (error, expected, code) in cases {
            gw.storage.fail_sends(error);
            // The place of the one before is free again.
            for query in ["wait=stored", "wait=processed"] {
                let (status, _, body) = gw.send(query).await.unwrap();
                assert_eq!(status, expected);
                assert_eq!(body["error"]["code"], code);
                assert!(!body.to_string().contains(BACKEND_TEXT), "{body}");
            }
        }
    }

    /// Whatever ends a wait, the answer says that the command is stored.
    #[tokio::test(start_paused = true)]
    async fn stored_command_whose_wait_ends_is_pending() {
        let gw = gateway(GatewayConfig::default()).await;
        let asked = Instant::now();
        let (status, _, body) = gw.send("wait=processed").await.unwrap();
        let pending = json!({"status": "pending", "partition": 0, "offset": 0});
        assert_eq!((status, body), (202, pending));
        assert_eq!(asked.elapsed().as_secs(), 30);

        // A follower that fails while it waits, and does not come back.
        let open = gw.send("wait=output");
        until(|| gw.storage.sent().len() == 2).await;
        gw.storage.refuse_open(TYPE, What::Journal, 0, true);
        gw.storage.fail_next(TYPE, What::Journal, 0, 2);
        until(|| !gw.hub.ready(TYPE)).await;
        let (status, _, body) = open.await.unwrap();
        assert_eq!((status, &body["status"]), (202, &json!("pending")));
        gw.storage.refuse_open(TYPE, What::Journal, 0, false);
        until(|| gw.hub.ready(TYPE)).await;

        // The gateway stops: one waits for its outcome, one for an output.
        let output = gw.send("wait=output");
        until(|| gw.storage.sent().len() == 3).await;
        let processed = gw.send("wait=processed");
        until(|| gw.storage.sent().len() == 4).await;
        gw.command_decided(2, 9);
        sleep(Duration::from_secs(1)).await;
        assert!(!output.is_finished() && !processed.is_finished());
        gw.hub.shutdown().await;
        let (status, _, body) = output.await.unwrap();
        let known = json!({"status": "pending", "partition": 0, "offset": 2, "seq": 9});
        assert_eq!((status, body), (202, known));
        let (status, _, body) = processed.await.unwrap();
        let unknown = json!({"status": "pending", "partition": 0, "offset": 3});
        assert_eq!((status, body), (202, unknown));
        // Later ones may not wait, but nothing is stored either.
        assert_eq!(gw.send("wait=processed").await.unwrap().0, 503);
        assert_eq!(gw.storage.sends_asked(), 4);
    }
}
