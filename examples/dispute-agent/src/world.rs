//! `world`: everything outside Truso in the demo, in one HTTP server.
//!
//! It answers the dispute agent's tools (`/order`, `/shipment`, `/fraud`,
//! `/submit`, `/submit/status`) and an OpenAI-compatible LLM
//! (`/v1/chat/completions`) from a script, and records every request in a
//! ledger (`GET /ledger`) that the demo's checks compare Truso against. All
//! answers follow from what was sent; all data is synthetic.
//!
//! The control routes (`POST /control/...`) hold an answer, inject failures,
//! change the LLM's behaviour, turn off the card network's deduplication and
//! reset everything.
//!
//! A submission held before it is performed is performed at its release only
//! if the caller is still connected, its status was not asked in the meantime
//! and less than the commit window has passed since it arrived. So an answer
//! `not_done` of `/submit/status` stays true of the request it was asked
//! about.
//!
//! Every request is in the ledger but two kinds: a status request without a
//! `call_id`, and a body over the size limit of `axum` (2 MB). Both are
//! refused before the server reads them.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use percent_encoding::percent_decode_str;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep, timeout};

use crate::tools::{MAX_FRAUD_SCORE, TOOL_TIMEOUT};
use crate::{ASSESS, Decision, NetworkAnswer, amount_cents};

/// Length in bytes of the proof-of-delivery document of every shipment,
/// above the runtime's blob threshold of 64 KiB.
pub const PROOF_BYTES: usize = 96 * 1024;

/// The scripted LLM accepts a chargeback of fewer cents than this and fights
/// any other.
pub const ACCEPT_BELOW_CENTS: u64 = 2_500;

/// The delay of a late LLM answer: every one in mode `slow`.
pub const SLOW_DELAY: Duration = Duration::from_secs(3);

/// The delay of an LLM answer meant to come when nobody waits for it any
/// more.
pub const TOO_LATE_DELAY: Duration = Duration::from_secs(90);

/// The longest a request is held without a release.
const MAX_HOLD: Duration = Duration::from_secs(120);

/// Start of the system text of the runtime's summary request.
const SUMMARY_SYSTEM: &str = "You keep a running summary";

/// The server's state and router. Clones share the state.
#[derive(Clone)]
pub struct World {
    shared: Arc<Shared>,
}

struct Shared {
    state: Mutex<Ledger>,
    commit_window: Duration,
}

/// A route that is counted in the ledger.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
enum Route {
    Order,
    Shipment,
    Fraud,
    Submit,
    Status,
    Llm,
}

/// What became of a request.
#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    /// Received, answer not yet decided (a late LLM answer).
    Pending,
    /// Carried out and answered.
    Performed,
    /// A submission known by its call id: the first answer again.
    Repeat,
    /// Held now.
    Holding,
    /// The caller left while it waited.
    Abandoned,
    /// Held before it was performed, then its status was answered `not_done`
    /// within the commit window: never performed.
    Voided,
    /// Held past the commit window: never performed.
    Expired,
    /// Answered with an injected failure.
    Failed,
    /// Refused as unreadable.
    Rejected,
    /// Status answered `done`.
    Done,
    /// Status answered `not_done`.
    NotDone,
}

/// One request, in the ledger's `calls`.
#[derive(Serialize, Clone, Debug)]
struct Call {
    seq: u64,
    route: Route,
    dispute: String,
    call_id: Option<String>,
    performed: bool,
    held: bool,
    outcome: Outcome,
    /// Of a held submission: when its status was first asked.
    status_asked: Option<Asked>,
    #[serde(skip)]
    arrived: Instant,
}

/// Whether a held submission's status was first asked within its commit window
/// (`early`) or after it (`late`), also if it was performed before that.
#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Asked {
    Early,
    Late,
}

/// One LLM request, in the ledger's `llm`.
#[derive(Serialize, Clone, Debug)]
struct LlmCall {
    seq: u64,
    dispute: String,
    kind: LlmKind,
    system: Option<String>,
    messages: Vec<Value>,
    answer: LlmAnswer,
    /// How late the answer is sent, in seconds.
    delay_s: u64,
}

/// What an LLM request was answered with.
#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum LlmAnswer {
    /// What was asked for.
    Usable,
    /// Text where a call of the tool was asked for.
    OffShape,
    /// A refusal.
    Refused,
    /// What was asked for, [`TOO_LATE_DELAY`] late.
    TooLate,
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum LlmKind {
    Assess,
    Note,
    Summary,
}

#[derive(Serialize, Default)]
struct Counts {
    received: u64,
    performed: u64,
    held: u64,
}

/// When a held request is held: before it is performed, or with only its
/// answer withheld.
#[derive(Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum At {
    #[default]
    Before,
    After,
}

#[derive(Deserialize, Clone, Copy, Debug, Default)]
#[serde(rename_all = "snake_case")]
enum LlmMode {
    #[default]
    Normal,
    OffShape,
    Refuse,
    Slow,
    /// Assessments only, by the number the dispute's id ends in, modulo 10:
    /// 0 off shape, 1 too late, 3 refused, 6 off shape and slow, 8 slow.
    /// Every other request as in `Normal`.
    Mixed,
}

impl LlmMode {
    /// How a request is answered, and how late.
    fn answer(self, kind: LlmKind, dispute: &str) -> (LlmAnswer, Duration) {
        const NOW: Duration = Duration::ZERO;
        match self {
            LlmMode::Normal => (LlmAnswer::Usable, NOW),
            LlmMode::OffShape if kind == LlmKind::Assess => (LlmAnswer::OffShape, NOW),
            LlmMode::OffShape => (LlmAnswer::Usable, NOW),
            LlmMode::Refuse => (LlmAnswer::Refused, NOW),
            LlmMode::Slow => (LlmAnswer::Usable, SLOW_DELAY),
            LlmMode::Mixed if kind == LlmKind::Assess => match dispute.chars().last() {
                Some('0') => (LlmAnswer::OffShape, NOW),
                Some('1') => (LlmAnswer::TooLate, TOO_LATE_DELAY),
                Some('3') => (LlmAnswer::Refused, NOW),
                Some('6') => (LlmAnswer::OffShape, SLOW_DELAY),
                Some('8') => (LlmAnswer::Usable, SLOW_DELAY),
                _ => (LlmAnswer::Usable, NOW),
            },
            LlmMode::Mixed => (LlmAnswer::Usable, NOW),
        }
    }
}

#[derive(Deserialize)]
struct Hold {
    route: Route,
    dispute: String,
    #[serde(default)]
    at: At,
}

#[derive(Default)]
struct Ledger {
    /// Never reset, so that a request from before a reset matches nothing.
    seq: u64,
    calls: Vec<Call>,
    llm: Vec<LlmCall>,
    /// Answers of performed submissions, by call id.
    submissions: HashMap<String, NetworkAnswer>,
    /// Submissions performed per dispute, for their references.
    performed: HashMap<String, u64>,
    holds: Vec<Hold>,
    held: Vec<oneshot::Sender<()>>,
    failures: HashMap<Route, u32>,
    mode: LlmMode,
    /// Whether the card network forgets call ids (`dedupe: false`).
    forgetful: bool,
}

/// What performing a request does.
enum Work {
    /// Answers, changing nothing.
    Answer(Value),
    /// Submits to the card network.
    Submit { call_id: String, amount_cents: u64 },
}

impl Ledger {
    fn record(&mut self, route: Route, dispute: &str, call_id: Option<String>) -> u64 {
        self.seq += 1;
        self.calls.push(Call {
            seq: self.seq,
            route,
            dispute: dispute.to_owned(),
            call_id,
            performed: false,
            held: false,
            outcome: Outcome::Pending,
            status_asked: None,
            arrived: Instant::now(),
        });
        self.seq
    }

    fn call(&mut self, seq: u64) -> Option<&mut Call> {
        self.calls.iter_mut().find(|call| call.seq == seq)
    }

    /// Records how a request ended.
    fn end(&mut self, seq: u64, outcome: Outcome) {
        if let Some(call) = self.call(seq) {
            call.outcome = outcome;
            call.performed |= matches!(
                outcome,
                Outcome::Performed | Outcome::Done | Outcome::NotDone
            );
        }
    }

    fn perform(&mut self, dispute: &str, work: &Work) -> (Value, Outcome) {
        match work {
            Work::Answer(answer) => (answer.clone(), Outcome::Performed),
            Work::Submit {
                call_id,
                amount_cents,
            } => {
                if !self.forgetful
                    && let Some(answer) = self.submissions.get(call_id)
                {
                    return (json!(answer), Outcome::Repeat);
                }
                let n = self.performed.entry(dispute.to_owned()).or_default();
                *n += 1;
                let answer = NetworkAnswer {
                    reference: format!("NET-{dispute}-{n}"),
                    won: !(amount_cents / 100).is_multiple_of(3),
                };
                let body = json!(answer);
                if !self.forgetful {
                    self.submissions.insert(call_id.clone(), answer);
                }
                (body, Outcome::Performed)
            }
        }
    }

    /// Fails, holds or performs the recorded request `seq`, as told.
    fn admit(&mut self, seq: u64, route: Route, dispute: &str, work: &Work) -> Admitted {
        if let Some(left) = self.failures.get_mut(&route)
            && *left > 0
        {
            *left -= 1;
            self.end(seq, Outcome::Failed);
            tracing::info!(?route, dispute, "injected failure");
            return Admitted::Answer(error(StatusCode::SERVICE_UNAVAILABLE, "injected failure"));
        }
        let armed = self
            .holds
            .iter()
            .position(|hold| hold.route == route && hold.dispute == dispute);
        let at = armed.map(|i| self.holds.remove(i).at);
        let done = (at != Some(At::Before)).then(|| self.perform(dispute, work));
        if let (None, Some((answer, outcome))) = (at, &done) {
            self.end(seq, *outcome);
            tracing::info!(?route, dispute, ?outcome, "answered");
            return Admitted::Answer(Json(answer).into_response());
        }
        let (release, released) = oneshot::channel();
        self.held.push(release);
        if let Some(call) = self.call(seq) {
            call.held = true;
            call.performed = matches!(done, Some((_, Outcome::Performed)));
            call.outcome = Outcome::Holding;
        }
        tracing::info!(?route, dispute, "holding");
        Admitted::Held { released, done }
    }

    /// Notes on every held submission of `call_id` when its status was first
    /// asked. With `not_done`, one still waiting to be performed never will
    /// be: `voided` if it still could have been, `expired` if not.
    fn status_asked(&mut self, call_id: &str, not_done: bool, window: Duration) {
        for call in &mut self.calls {
            if call.route != Route::Submit || !call.held || call.call_id.as_deref() != Some(call_id)
            {
                continue;
            }
            let asked = if call.arrived.elapsed() >= window {
                Asked::Late
            } else {
                Asked::Early
            };
            call.status_asked.get_or_insert(asked);
            if not_done && call.outcome == Outcome::Holding && !call.performed {
                call.outcome = match asked {
                    Asked::Early => Outcome::Voided,
                    Asked::Late => Outcome::Expired,
                };
            }
        }
    }

    fn routes(&self) -> BTreeMap<Route, BTreeMap<&str, Counts>> {
        let mut routes: BTreeMap<Route, BTreeMap<&str, Counts>> = BTreeMap::new();
        for call in &self.calls {
            let counts = routes
                .entry(call.route)
                .or_default()
                .entry(&call.dispute)
                .or_default();
            counts.received += 1;
            counts.performed += u64::from(call.performed);
            counts.held += u64::from(call.held);
        }
        routes
    }
}

/// What became of a request at its admission.
enum Admitted {
    /// It is answered.
    Answer(Response),
    /// It waits for its release; `done` is what was performed already.
    Held {
        released: oneshot::Receiver<()>,
        done: Option<(Value, Outcome)>,
    },
}

/// Marks a request whose future is dropped while it waits.
struct Waiting<'a> {
    world: &'a World,
    seq: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut ledger = self.world.lock();
        if let Some(call) = ledger.call(self.seq)
            && matches!(call.outcome, Outcome::Pending | Outcome::Holding)
        {
            call.outcome = Outcome::Abandoned;
            tracing::info!(route = ?call.route, dispute = %call.dispute, "caller left");
        }
    }
}

impl Default for World {
    fn default() -> World {
        World::new()
    }
}

impl World {
    /// A server with an empty ledger. A held submission is performed only
    /// within 9 s of its arrival, inside the tool's timeout.
    pub fn new() -> World {
        World {
            shared: Arc::new(Shared {
                state: Mutex::default(),
                commit_window: TOOL_TIMEOUT - Duration::from_secs(1),
            }),
        }
    }

    /// Sets the time after its arrival within which a held submission may
    /// still be performed; it must stay under the tool's timeout. Call it
    /// before [`World::router`]: it starts a new, empty state.
    pub fn commit_window(self, window: Duration) -> World {
        World {
            shared: Arc::new(Shared {
                state: Mutex::default(),
                commit_window: window,
            }),
        }
    }

    /// The routes of the server.
    pub fn router(&self) -> Router {
        Router::new()
            .route("/order", post(order))
            .route("/shipment", post(shipment))
            .route("/fraud", post(fraud))
            .route("/submit", post(submit))
            .route("/submit/status", get(status))
            .route("/v1/chat/completions", post(completions))
            .route("/ledger", get(ledger))
            .route("/control/hold", post(hold))
            .route("/control/release", post(release))
            .route("/control/fail", post(fail))
            .route("/control/llm", post(llm_mode))
            .route("/control/submit", post(submit_mode))
            .route("/control/reset", post(reset))
            .with_state(self.clone())
    }

    fn lock(&self) -> MutexGuard<'_, Ledger> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Records a request, delays it, then fails, holds or performs it as
    /// told. Without a delay all of it happens under one lock, so no status
    /// query or reset comes between the record and what is done about it.
    async fn serve(
        &self,
        route: Route,
        dispute: &str,
        call_id: Option<String>,
        delay: Duration,
        llm: Option<LlmCall>,
        work: Work,
    ) -> Response {
        let (seq, admitted) = {
            let mut ledger = self.lock();
            let seq = ledger.record(route, dispute, call_id);
            ledger.llm.extend(llm.map(|llm| LlmCall { seq, ..llm }));
            let admitted = delay
                .is_zero()
                .then(|| ledger.admit(seq, route, dispute, &work));
            (seq, admitted)
        };
        // Declared ahead of every later lock guard, so dropped after it.
        let _waiting = Waiting { world: self, seq };
        let admitted = match admitted {
            Some(admitted) => admitted,
            None => {
                sleep(delay).await;
                let mut ledger = self.lock();
                // Gone after a reset: nothing armed since is for it.
                if ledger.call(seq).is_none() {
                    return not_executed();
                }
                ledger.admit(seq, route, dispute, &work)
            }
        };
        let (released, done) = match admitted {
            Admitted::Answer(response) => return response,
            Admitted::Held { released, done } => (released, done),
        };
        // A release, a reset or the longest hold: each ends the wait.
        let _ = timeout(MAX_HOLD, released).await;
        let mut ledger = self.lock();
        let Some(call) = ledger.call(seq) else {
            return not_executed();
        };
        let arrived = call.arrived;
        let dead = matches!(call.outcome, Outcome::Voided | Outcome::Expired);
        let (answer, outcome) = match done {
            Some(done) => done,
            None if dead => return not_executed(),
            None if matches!(work, Work::Submit { .. })
                && arrived.elapsed() >= self.shared.commit_window =>
            {
                ledger.end(seq, Outcome::Expired);
                tracing::info!(?route, dispute, "held past the commit window");
                return not_executed();
            }
            None => ledger.perform(dispute, &work),
        };
        ledger.end(seq, outcome);
        tracing::info!(?route, dispute, ?outcome, "released");
        Json(answer).into_response()
    }

    /// Records a request that cannot be read, and refuses it.
    fn refuse(&self, route: Route, dispute: &str, call_id: Option<String>) -> Response {
        let mut ledger = self.lock();
        let seq = ledger.record(route, dispute, call_id);
        ledger.end(seq, Outcome::Rejected);
        tracing::warn!(?route, dispute, "unreadable request");
        error(StatusCode::BAD_REQUEST, "unreadable request")
    }
}

fn error(status: StatusCode, text: &str) -> Response {
    (status, Json(json!({"error": text}))).into_response()
}

/// The answer of a request that was not and will not be performed: `429`,
/// which the runtime's tool reads as not executed.
fn not_executed() -> Response {
    error(StatusCode::TOO_MANY_REQUESTS, "not executed")
}

/// The body as JSON, and the dispute it names (empty if it names none).
fn read(body: &Bytes) -> (Value, String) {
    let body: Value = serde_json::from_slice(body).unwrap_or_default();
    let dispute = body["dispute_id"].as_str().unwrap_or_default().to_owned();
    (body, dispute)
}

/// A stable hash (FNV-1a), so answers are the same in every build.
fn hash(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The call id of a tool's request: its percent-decoded idempotency key.
fn call_id(headers: &HeaderMap) -> Option<String> {
    let key = headers.get("Idempotency-Key")?.to_str().ok()?;
    let id = percent_decode_str(key).decode_utf8().ok()?;
    Some(id.into_owned())
}

/// Serves a lookup whose answer follows from the dispute id.
async fn lookup(
    world: &World,
    route: Route,
    headers: &HeaderMap,
    body: &Bytes,
    answer: impl FnOnce(&str) -> Value,
) -> Response {
    let (_, dispute) = read(body);
    if dispute.is_empty() {
        return world.refuse(route, &dispute, call_id(headers));
    }
    let work = Work::Answer(answer(&dispute));
    world
        .serve(
            route,
            &dispute,
            call_id(headers),
            Duration::ZERO,
            None,
            work,
        )
        .await
}

async fn order(State(world): State<World>, headers: HeaderMap, body: Bytes) -> Response {
    lookup(&world, Route::Order, &headers, &body, |dispute| {
        let hash = hash(dispute);
        let item = ["headphones", "keyboard", "monitor", "chair"][(hash % 4) as usize];
        json!({"item": item, "amount_cents": amount_cents(dispute)})
    })
    .await
}

async fn shipment(State(world): State<World>, headers: HeaderMap, body: Bytes) -> Response {
    lookup(&world, Route::Shipment, &headers, &body, |dispute| {
        let hash = hash(dispute);
        let carrier = ["Parcelly", "NorthPost", "VanGo"][(hash % 3) as usize];
        let mut proof = String::from("PROOF OF DELIVERY (synthetic)\n");
        proof.push_str(&"scan: parcel handed over, signature on file\n".repeat(PROOF_BYTES / 32));
        // ASCII, so any length is a character boundary.
        proof.truncate(PROOF_BYTES);
        json!({
            "carrier": carrier,
            "delivered": !hash.is_multiple_of(5),
            "tracking": format!("TRK-{hash:016x}"),
            "proof_of_delivery": proof,
        })
    })
    .await
}

async fn fraud(State(world): State<World>, headers: HeaderMap, body: Bytes) -> Response {
    lookup(&world, Route::Fraud, &headers, &body, |dispute| {
        json!({
            "score": hash(dispute) % (u64::from(MAX_FRAUD_SCORE) + 1),
            "cardholder": format!("CARDHOLDER-{dispute}"),
        })
    })
    .await
}

async fn submit(State(world): State<World>, headers: HeaderMap, body: Bytes) -> Response {
    let (body, dispute) = read(&body);
    let call_id = call_id(&headers);
    let amount_cents = body["amount_cents"].as_u64();
    let (false, Some(id), Some(amount_cents)) = (dispute.is_empty(), &call_id, amount_cents) else {
        return world.refuse(Route::Submit, &dispute, call_id);
    };
    let id = id.clone();
    let work = Work::Submit {
        call_id: id.clone(),
        amount_cents,
    };
    world
        .serve(
            Route::Submit,
            &dispute,
            Some(id),
            Duration::ZERO,
            None,
            work,
        )
        .await
}

#[derive(Deserialize)]
struct StatusQuery {
    call_id: String,
}

/// Answers whether a submission was performed, and voids every held one of
/// that call id it answers `not_done` for.
async fn status(State(world): State<World>, Query(query): Query<StatusQuery>) -> Response {
    let call_id = query.call_id;
    // A call id is `<agent id>:<number>`, and the agent's id is the dispute's.
    let dispute = call_id
        .rsplit_once(':')
        .map_or(call_id.as_str(), |(dispute, _)| dispute)
        .to_owned();
    let mut ledger = world.lock();
    let seq = ledger.record(Route::Status, &dispute, Some(call_id.clone()));
    let (answer, outcome) = match ledger.submissions.get(&call_id) {
        Some(result) => (json!({"status": "done", "result": result}), Outcome::Done),
        None => (json!({"status": "not_done"}), Outcome::NotDone),
    };
    let not_done = outcome == Outcome::NotDone;
    ledger.status_asked(&call_id, not_done, world.shared.commit_window);
    ledger.end(seq, outcome);
    tracing::info!(dispute, ?outcome, "status asked");
    Json(answer).into_response()
}

// ---- The scripted LLM -----------------------------------------------------------

async fn completions(State(world): State<World>, body: Bytes) -> Response {
    let mode = world.lock().mode;
    let Some((request, answer)) = script(&body, mode) else {
        return world.refuse(Route::Llm, "", None);
    };
    let delay = Duration::from_secs(request.delay_s);
    let dispute = request.dispute.clone();
    let work = Work::Answer(answer);
    world
        .serve(Route::Llm, &dispute, None, delay, Some(request), work)
        .await
}

/// The record and the answer of an LLM request; `None` if the script has no
/// answer for it.
fn script(body: &Bytes, mode: LlmMode) -> Option<(LlmCall, Value)> {
    let request: Value = serde_json::from_slice(body).ok()?;
    let mut messages = request["messages"].as_array()?.clone();
    let system = (messages.first()?["role"] == "system")
        .then(|| messages.remove(0))
        .and_then(|message| message["content"].as_str().map(str::to_owned));
    let text = |message: &Value| message["content"].as_str().unwrap_or_default().to_owned();
    let last = messages.last().map(text).unwrap_or_default();
    let assessing = request["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|tool| tool["function"]["name"] == ASSESS));
    let kind = if assessing {
        LlmKind::Assess
    } else if system
        .as_deref()
        .is_some_and(|s| s.starts_with(SUMMARY_SYSTEM))
    {
        LlmKind::Summary
    } else {
        LlmKind::Note
    };
    let (dispute, message, finish) = match kind {
        LlmKind::Assess => {
            let case: Value = serde_json::from_str(&last).ok()?;
            let dispute = case["dispute_id"].as_str()?.to_owned();
            let amount = case["amount_cents"].as_u64()?;
            let (message, finish) = assessment(&dispute, amount);
            (dispute, message, finish)
        }
        LlmKind::Note => {
            // The case file is the first JSON object of the system text; a
            // summary may follow it.
            let system = system.as_deref()?;
            let case = serde_json::Deserializer::from_str(&system[system.find('{')?..])
                .into_iter::<Value>()
                .next()?
                .ok()?;
            let dispute = case["dispute_id"].as_str()?.to_owned();
            let (message, finish) = said(&format!(
                "Dispute {dispute}: noted. The case is {} cents {}, reason {}. You wrote {} \
                 characters.",
                case["amount_cents"],
                case["currency"].as_str().unwrap_or_default(),
                case["reason"].as_str().unwrap_or_default(),
                last.chars().count(),
            ));
            (dispute, message, finish)
        }
        LlmKind::Summary => {
            let dispute = summarised(&last).unwrap_or_default();
            let (previous, turns) = last.split_once("New turns:\n")?;
            let before = previous
                .split_once("scripted summary of ")
                .and_then(|(_, rest)| rest.split_once(' '))
                .and_then(|(n, _)| n.parse::<usize>().ok())
                .unwrap_or(0);
            let new = turns
                .lines()
                .filter(|line| line.starts_with("user: ") || line.starts_with("assistant: "))
                .count();
            let (message, finish) = said(&format!(
                "Dispute {dispute}: scripted summary of {} earlier turns.",
                before + new
            ));
            (dispute, message, finish)
        }
    };
    let (answer, delay) = mode.answer(kind, &dispute);
    let (message, finish) = match answer {
        LlmAnswer::Usable | LlmAnswer::TooLate => (message, finish),
        LlmAnswer::OffShape => said("I would rather discuss this case than decide it."),
        LlmAnswer::Refused => (
            json!({"role": "assistant", "content": null,
                   "refusal": "I cannot help with this request."}),
            "stop",
        ),
    };
    let prompt_tokens = body.len() / 4;
    let completion_tokens = message.to_string().len() / 4;
    let body = json!({
        "id": "chatcmpl-scripted",
        "object": "chat.completion",
        "created": 0,
        "model": request["model"],
        "choices": [{"index": 0, "message": message, "finish_reason": finish}],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    });
    let record = LlmCall {
        seq: 0,
        dispute,
        kind,
        system,
        messages,
        answer,
        delay_s: delay.as_secs(),
    };
    Some((record, body))
}

/// The dispute of a summary request, from a line this script wrote earlier:
/// a note answer in the transcript, or the previous summary. What the
/// merchant wrote is not read.
fn summarised(request: &str) -> Option<String> {
    request.lines().find_map(|line| {
        let (rest, after) = match line.strip_prefix("assistant: Dispute ") {
            Some(rest) => (rest, ": noted. "),
            None => (line.strip_prefix("Dispute ")?, ": scripted summary of "),
        };
        rest.split_once(after)
            .map(|(dispute, _)| dispute.to_owned())
    })
}

/// A plain text answer.
fn said(text: &str) -> (Value, &'static str) {
    (json!({"role": "assistant", "content": text}), "stop")
}

/// The `assess` call for a chargeback of `amount` cents.
fn assessment(dispute: &str, amount: u64) -> (Value, &'static str) {
    let (decision, reason) = if amount < ACCEPT_BELOW_CENTS {
        (Decision::Accept, "too small to be worth contesting")
    } else {
        (Decision::Fight, "the records support the charge")
    };
    let arguments = json!({
        "decision": decision,
        "reasons": [format!("{amount} cents: {reason}.")],
        "draft": format!("We contest chargeback {dispute}: the order records are attached."),
    });
    let call = json!({
        "id": format!("call_{:016x}", hash(dispute)),
        "type": "function",
        "function": {"name": ASSESS, "arguments": arguments.to_string()},
    });
    (
        json!({"role": "assistant", "content": null, "tool_calls": [call]}),
        "tool_calls",
    )
}

// ---- Ledger and control ---------------------------------------------------------

async fn ledger(State(world): State<World>) -> Response {
    let ledger = world.lock();
    Json(json!({
        "routes": ledger.routes(),
        "calls": ledger.calls,
        "llm": ledger.llm,
    }))
    .into_response()
}

/// The body of a control request, or the answer refusing it.
fn control<T: DeserializeOwned>(body: &Bytes) -> Result<T, Box<Response>> {
    serde_json::from_slice(body).map_err(|e| {
        Box::new(error(
            StatusCode::BAD_REQUEST,
            &format!("bad control request: {e}"),
        ))
    })
}

fn done() -> Response {
    Json(json!({})).into_response()
}

async fn hold(State(world): State<World>, body: Bytes) -> Response {
    match control::<Hold>(&body) {
        Ok(hold) if hold.route != Route::Status => {
            world.lock().holds.push(hold);
            done()
        }
        Ok(_) => error(StatusCode::BAD_REQUEST, "status requests cannot be held"),
        Err(refused) => *refused,
    }
}

/// Releases every held request and drops the holds not yet taken.
async fn release(State(world): State<World>) -> Response {
    let held = {
        let mut ledger = world.lock();
        ledger.holds.clear();
        std::mem::take(&mut ledger.held)
    };
    // One whose caller left has no receiver any more.
    let released = held
        .into_iter()
        .filter_map(|release| release.send(()).ok())
        .count();
    Json(json!({"released": released})).into_response()
}

#[derive(Deserialize)]
struct Fail {
    route: Route,
    times: u32,
}

async fn fail(State(world): State<World>, body: Bytes) -> Response {
    match control::<Fail>(&body) {
        Ok(fail) if fail.route != Route::Status => {
            world.lock().failures.insert(fail.route, fail.times);
            done()
        }
        Ok(_) => error(StatusCode::BAD_REQUEST, "status requests cannot be failed"),
        Err(refused) => *refused,
    }
}

#[derive(Deserialize)]
struct Mode {
    mode: LlmMode,
}

async fn llm_mode(State(world): State<World>, body: Bytes) -> Response {
    match control::<Mode>(&body) {
        Ok(Mode { mode }) => {
            world.lock().mode = mode;
            done()
        }
        Err(refused) => *refused,
    }
}

#[derive(Deserialize)]
struct Dedupe {
    dedupe: bool,
}

/// `dedupe: false` makes the card network forget call ids: every submission
/// is performed and every status is `not_done`. It exists so that the check
/// of exactly one submission can be shown to fail.
async fn submit_mode(State(world): State<World>, body: Bytes) -> Response {
    match control::<Dedupe>(&body) {
        Ok(Dedupe { dedupe }) => {
            let mut ledger = world.lock();
            ledger.forgetful = !dedupe;
            if !dedupe {
                ledger.submissions.clear();
            }
            done()
        }
        Err(refused) => *refused,
    }
}

async fn reset(State(world): State<World>) -> Response {
    let mut ledger = world.lock();
    let seq = ledger.seq;
    // Dropping the held senders wakes their requests, which find no record.
    *ledger = Ledger {
        seq,
        ..Ledger::default()
    };
    done()
}
