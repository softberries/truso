//! The `world` server, over real HTTP, driven by the runtime's own tool and
//! LLM clients where the app uses them.

use std::sync::Arc;
use std::time::Duration;

use dispute_agent::world::World;
use dispute_agent::{
    ASSESS, Bounded, ChargebackEvent, Dispute, DisputeCommand, FRAUD, ORDER, Outcome, SHIPMENT,
    SUBMIT, Stage, amount_cents, tools,
};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::time::{Instant, sleep, timeout};
use truso_core::{
    Block, ConversationPolicy, LlmOutput, LlmRequest, Message, Role, RollingSummariser, StopReason,
    Summariser, ToolSpec,
};
use truso_effects::{
    HttpTool, LlmError, LlmProvider, OpenAiProvider, Tool, ToolCall, ToolError, ToolStatus,
};
use truso_testkit::AgentHarness;
use url::Url;

/// The deadline of every wait of these tests.
const T: Duration = Duration::from_secs(20);

struct Server {
    url: String,
    http: reqwest::Client,
}

impl Server {
    async fn start() -> Server {
        Server::of(World::new()).await
    }

    async fn of(world: World) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = world.router();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Server {
            url,
            http: reqwest::Client::new(),
        }
    }

    async fn send(&self, path: &str, call: Option<&str>, body: String) -> (u16, String) {
        let mut request = self
            .http
            .post(format!("{}{path}", self.url))
            .timeout(T)
            .header("content-type", "application/json")
            .body(body);
        if let Some(call) = call {
            request = request.header("Idempotency-Key", call);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.text().await.unwrap())
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let (status, text) = self.send(path, None, body.to_string()).await;
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    async fn ok(&self, path: &str, body: Value) -> Value {
        let (status, answer) = self.post(path, body).await;
        assert_eq!(status, 200, "{path}: {answer}");
        answer
    }

    async fn ledger(&self) -> Value {
        let url = format!("{}/ledger", self.url);
        let text = self.http.get(url).timeout(T).send().await.unwrap();
        serde_json::from_str(&text.text().await.unwrap()).unwrap()
    }

    /// received, performed, held.
    async fn counts(&self, route: &str, dispute: &str) -> (u64, u64, u64) {
        let ledger = self.ledger().await;
        let counts = &ledger["routes"][route][dispute];
        let count = |name: &str| counts[name].as_u64().unwrap_or(0);
        (count("received"), count("performed"), count("held"))
    }

    /// The outcomes of the recorded requests, as `route:outcome`, in order.
    async fn outcomes(&self) -> Vec<String> {
        let ledger = self.ledger().await;
        ledger["calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| {
                format!(
                    "{}:{}",
                    call["route"].as_str().unwrap(),
                    call["outcome"].as_str().unwrap()
                )
            })
            .collect()
    }

    async fn until_outcome(&self, wanted: &str) {
        let deadline = Instant::now() + T;
        while !self.outcomes().await.iter().any(|o| o == wanted) {
            assert!(
                Instant::now() < deadline,
                "no {wanted}: {:?}",
                self.outcomes().await
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    fn tool(&self, name: &str) -> HttpTool {
        tools(&Url::parse(&self.url).unwrap())
            .unwrap()
            .into_iter()
            .find(|tool| tool.name() == name)
            .unwrap()
    }
}

fn call(dispute: &str, seq: u64, args: Value) -> ToolCall {
    ToolCall {
        call_id: serde_json::from_value(json!(format!("{dispute}:{seq}"))).unwrap(),
        agent_id: serde_json::from_value(json!(dispute)).unwrap(),
        args,
    }
}

fn submission(dispute: &str) -> ToolCall {
    call(
        dispute,
        4,
        json!({"dispute_id": dispute, "amount_cents": 9000, "currency": "EUR", "draft": "d"}),
    )
}

fn lookup(dispute: &str) -> Value {
    json!({"dispute_id": dispute, "order_id": "o-1"})
}

#[tokio::test]
async fn lookups_are_deterministic_and_of_the_apps_shape() {
    let server = Server::start().await;
    for (route, dispute) in [(ORDER, "d-1"), (SHIPMENT, "d-1"), (FRAUD, "d-1")] {
        let path = format!("/{route}");
        let first = server.send(&path, None, lookup(dispute).to_string()).await;
        let second = server.send(&path, None, lookup(dispute).to_string()).await;
        assert_eq!(first, second, "{route}");
        assert_eq!(server.counts(route, dispute).await, (2, 2, 0), "{route}");
    }
    let order = server.ok("/order", lookup("d-1")).await;
    assert!(order["item"].is_string() && order["amount_cents"].is_u64());
    let shipment = server.ok("/shipment", lookup("d-1")).await;
    assert!(shipment["carrier"].is_string() && shipment["delivered"].is_boolean());
    let proof = shipment["proof_of_delivery"].as_str().unwrap();
    assert_eq!(proof.len(), 96 * 1024);
    let other = server.ok("/shipment", lookup("d-2")).await;
    assert_eq!(
        other["proof_of_delivery"].as_str().unwrap().len(),
        96 * 1024
    );
    for id in 0..50 {
        let id = format!("d-{id}");
        let fraud = server.ok("/fraud", lookup(&id)).await;
        assert!(fraud["score"].as_u64().unwrap() <= 100);
        assert_eq!(fraud["cardholder"], format!("CARDHOLDER-{id}"));
    }
    // The ledger, which the driver prints from, holds no marker.
    assert!(!server.ledger().await.to_string().contains("CARDHOLDER"));
}

#[tokio::test]
async fn a_submission_is_performed_once_per_call_id() {
    let server = Server::start().await;
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    let first = tool.call(&call).await.unwrap();
    assert!(first["reference"].is_string() && first["won"].is_boolean());
    let second = tool.call(&call).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(server.counts(SUBMIT, "d-1").await, (2, 1, 0));
    assert_eq!(tool.status(&call).await, ToolStatus::Done(Ok(first)));
    assert_eq!(server.counts("status", "d-1").await, (2, 2, 0));
    assert_eq!(
        server.outcomes().await,
        [
            "status:not_done",
            "submit:performed",
            "submit:repeat",
            "status:done"
        ]
    );
}

#[tokio::test]
async fn call_ids_are_percent_decoded() {
    let server = Server::start().await;
    let tool = server.tool(SUBMIT);
    let call = submission("zamówienie 7%");
    let answer = tool.call(&call).await.unwrap();
    assert_eq!(tool.status(&call).await, ToolStatus::Done(Ok(answer)));
    assert_eq!(
        server.ledger().await["calls"][0]["call_id"],
        "zamówienie 7%:4"
    );
}

#[tokio::test]
async fn without_dedupe_a_repeat_is_performed_again_and_status_forgets() {
    let server = Server::start().await;
    server.ok("/control/submit", json!({"dedupe": false})).await;
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    let first = tool.call(&call).await.unwrap();
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    let second = tool.call(&call).await.unwrap();
    assert_ne!(first["reference"], second["reference"]);
    assert_eq!(server.counts(SUBMIT, "d-1").await, (2, 2, 0));
}

#[tokio::test]
async fn a_held_response_is_released() {
    let server = Server::start().await;
    server
        .ok("/control/hold", json!({"route": "order", "dispute": "d-1"}))
        .await;
    // Another dispute is not held.
    server.ok("/order", lookup("d-2")).await;
    let tool = server.tool(ORDER);
    let request = call("d-1", 1, lookup("d-1"));
    let pending = tokio::spawn(async move { tool.call(&request).await });
    server.until_outcome("order:holding").await;
    assert_eq!(server.counts(ORDER, "d-1").await, (1, 0, 1));
    assert!(!pending.is_finished());
    let released = server.ok("/control/release", json!({})).await;
    assert_eq!(released["released"], 1);
    let answer = timeout(T, pending).await.unwrap().unwrap().unwrap();
    assert!(answer["item"].is_string());
    assert_eq!(server.counts(ORDER, "d-1").await, (1, 1, 1));
}

#[tokio::test]
async fn a_held_submission_is_performed_on_release_while_the_caller_waits() {
    let server = Server::start().await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let pending = tokio::spawn(async move { tool.call(&submission("d-1")).await });
    server.until_outcome("submit:holding").await;
    server.ok("/control/release", json!({})).await;
    timeout(T, pending).await.unwrap().unwrap().unwrap();
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 1, 1));
}

#[tokio::test]
async fn a_hold_that_outlives_its_caller_performs_nothing() {
    let server = Server::start().await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    let abandoned = call.clone();
    let pending = tokio::spawn(async move { tool.call(&abandoned).await });
    server.until_outcome("submit:holding").await;
    pending.abort();
    server.until_outcome("submit:abandoned").await;
    server.ok("/control/release", json!({})).await;
    let tool = server.tool(SUBMIT);
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 0, 1));
    tool.call(&call).await.unwrap();
    assert_eq!(server.counts(SUBMIT, "d-1").await, (2, 1, 1));
}

#[tokio::test]
async fn a_held_submission_answered_not_done_is_never_performed() {
    let server = Server::start().await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    // The caller stays connected, as a paused node does.
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    let held = call.clone();
    let pending = tokio::spawn(async move { tool.call(&held).await });
    server.until_outcome("submit:holding").await;
    let tool = server.tool(SUBMIT);
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    server.ok("/control/release", json!({})).await;
    let answer = timeout(T, pending).await.unwrap().unwrap();
    assert!(
        matches!(answer, Err(ToolError::NotExecuted(_))),
        "{answer:?}"
    );
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 0, 1));
}

#[tokio::test]
async fn a_held_submission_past_its_window_is_not_performed() {
    let server = Server::of(World::new().commit_window(Duration::from_millis(100))).await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let pending = tokio::spawn(async move { tool.call(&submission("d-1")).await });
    server.until_outcome("submit:holding").await;
    sleep(Duration::from_millis(200)).await;
    server.ok("/control/release", json!({})).await;
    let answer = timeout(T, pending).await.unwrap().unwrap();
    assert!(
        matches!(answer, Err(ToolError::NotExecuted(_))),
        "{answer:?}"
    );
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 0, 1));
}

#[tokio::test]
async fn a_hold_after_performing_keeps_only_the_answer() {
    let server = Server::start().await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1", "at": "after"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    let abandoned = call.clone();
    let pending = tokio::spawn(async move { tool.call(&abandoned).await });
    server.until_outcome("submit:holding").await;
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 1, 1));
    pending.abort();
    server.until_outcome("submit:abandoned").await;
    server.ok("/control/release", json!({})).await;
    let tool = server.tool(SUBMIT);
    assert!(matches!(tool.status(&call).await, ToolStatus::Done(Ok(_))));
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 1, 1));
}

#[tokio::test]
async fn failures_are_injected_the_asked_number_of_times() {
    let server = Server::start().await;
    server
        .ok("/control/fail", json!({"route": "submit", "times": 2}))
        .await;
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    for _ in 0..2 {
        assert!(matches!(
            tool.call(&call).await,
            Err(ToolError::Ambiguous(_))
        ));
    }
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    tool.call(&call).await.unwrap();
    assert_eq!(server.counts(SUBMIT, "d-1").await, (3, 1, 0));
}

#[tokio::test]
async fn reset_forgets_everything() {
    let server = Server::start().await;
    server.ok("/control/llm", json!({"mode": "refuse"})).await;
    server.ok("/control/submit", json!({"dedupe": false})).await;
    server
        .ok("/control/fail", json!({"route": "order", "times": 5}))
        .await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let pending = tokio::spawn(async move { tool.call(&submission("d-1")).await });
    server.until_outcome("submit:holding").await;
    server.ok("/control/reset", json!({})).await;
    let answer = timeout(T, pending).await.unwrap().unwrap();
    assert!(
        matches!(answer, Err(ToolError::NotExecuted(_))),
        "{answer:?}"
    );
    let ledger = server.ledger().await;
    assert_eq!(ledger["calls"], json!([]));
    assert_eq!(ledger["routes"], json!({}));
    server.ok("/order", lookup("d-1")).await;
    let tool = server.tool(SUBMIT);
    let call = submission("d-1");
    let first = tool.call(&call).await.unwrap();
    assert_eq!(tool.call(&call).await.unwrap(), first);
    let output = complete(&server, &assess_request("d-1", 9000)).await;
    assert_eq!(output.stop, StopReason::ToolUse);
}

#[tokio::test]
async fn requests_it_cannot_read_are_recorded_and_refused() {
    let server = Server::start().await;
    let (status, _) = server.send("/order", None, "not json".to_owned()).await;
    assert_eq!(status, 400);
    // A submission without its idempotency key.
    let (status, _) = server
        .send("/submit", None, lookup("d-1").to_string())
        .await;
    assert_eq!(status, 400);
    assert_eq!(
        server.outcomes().await,
        ["order:rejected", "submit:rejected"]
    );
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 0, 0));
}

// ---- Overlaps, resets and what the ledger says of them --------------------------

#[tokio::test]
async fn a_held_submission_overtaken_by_its_repeat_is_performed_once() {
    let server = Server::start().await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let held = tokio::spawn(async move { tool.call(&submission("d-1")).await });
    server.until_outcome("submit:holding").await;
    let second = server.tool(SUBMIT).call(&submission("d-1")).await.unwrap();
    server.ok("/control/release", json!({})).await;
    let first = timeout(T, held).await.unwrap().unwrap().unwrap();
    assert_eq!(first, second);
    assert_eq!(server.counts(SUBMIT, "d-1").await, (2, 1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submissions_of_one_call_id_sent_at_once_are_performed_once() {
    let server = Server::start().await;
    let tool = Arc::new(server.tool(SUBMIT));
    let sent: Vec<_> = (0..20)
        .map(|_| {
            let tool = Arc::clone(&tool);
            tokio::spawn(async move { tool.call(&submission("d-1")).await })
        })
        .collect();
    let mut answers = Vec::new();
    for call in sent {
        answers.push(timeout(T, call).await.unwrap().unwrap().unwrap());
    }
    answers.dedup();
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(server.counts(SUBMIT, "d-1").await, (20, 1, 0));
}

/// A request delayed past a reset is not carried out, and takes nothing
/// armed after it.
#[tokio::test]
async fn a_request_from_before_a_reset_does_nothing_after_it() {
    let server = Arc::new(Server::start().await);
    server.ok("/control/llm", json!({"mode": "slow"})).await;
    let body = json!({
        "model": "scripted",
        "messages": [{"role": "user", "content": case_file("d-1", 9000)}],
        "tools": [{"type": "function", "function": {"name": ASSESS}}],
    })
    .to_string();
    let old = tokio::spawn({
        let (server, body) = (Arc::clone(&server), body.clone());
        async move { server.send("/v1/chat/completions", None, body).await }
    });
    server.until_outcome("llm:pending").await;
    server.ok("/control/reset", json!({})).await;
    server
        .ok("/control/fail", json!({"route": "llm", "times": 1}))
        .await;
    let (status, _) = timeout(T, old).await.unwrap().unwrap();
    assert_eq!(status, 429);
    let (status, _) = server.send("/v1/chat/completions", None, body).await;
    assert_eq!(status, 503, "the failure armed after the reset was taken");
    assert_eq!(server.outcomes().await, ["llm:failed"]);
}

/// The first submit of the ledger: its outcome and when its status was asked.
async fn held_submit(server: &Server) -> (Value, Value) {
    let ledger = server.ledger().await;
    let call = ledger["calls"]
        .as_array()
        .unwrap()
        .iter()
        .find(|call| call["route"] == "submit")
        .unwrap();
    (call["outcome"].clone(), call["status_asked"].clone())
}

#[tokio::test]
async fn the_ledger_tells_an_early_status_query_from_a_late_one() {
    for (wait, outcome, asked) in [(0, "voided", "early"), (300, "expired", "late")] {
        let server = Server::of(World::new().commit_window(Duration::from_millis(200))).await;
        server
            .ok(
                "/control/hold",
                json!({"route": "submit", "dispute": "d-1"}),
            )
            .await;
        let tool = server.tool(SUBMIT);
        let pending = tokio::spawn(async move { tool.call(&submission("d-1")).await });
        server.until_outcome("submit:holding").await;
        assert_eq!(held_submit(&server).await.1, Value::Null);
        sleep(Duration::from_millis(wait)).await;
        let tool = server.tool(SUBMIT);
        assert_eq!(tool.status(&submission("d-1")).await, ToolStatus::NotDone);
        assert_eq!(
            held_submit(&server).await,
            (json!(outcome), json!(asked)),
            "after {wait} ms"
        );
        // Only the first query counts.
        sleep(Duration::from_millis(300)).await;
        tool.status(&submission("d-1")).await;
        server.ok("/control/release", json!({})).await;
        let answer = timeout(T, pending).await.unwrap().unwrap();
        assert!(
            matches!(answer, Err(ToolError::NotExecuted(_))),
            "{answer:?}"
        );
        assert_eq!(held_submit(&server).await, (json!(outcome), json!(asked)));
        assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 0, 1));
    }
}

/// A killed caller's request stays `abandoned`, and still says when its
/// status was asked.
#[tokio::test]
async fn an_abandoned_submission_says_when_its_status_was_asked() {
    let server = Server::start().await;
    server
        .ok(
            "/control/hold",
            json!({"route": "submit", "dispute": "d-1"}),
        )
        .await;
    let tool = server.tool(SUBMIT);
    let pending = tokio::spawn(async move { tool.call(&submission("d-1")).await });
    server.until_outcome("submit:holding").await;
    pending.abort();
    server.until_outcome("submit:abandoned").await;
    server.tool(SUBMIT).status(&submission("d-1")).await;
    assert_eq!(
        held_submit(&server).await,
        (json!("abandoned"), json!("early"))
    );
}

#[tokio::test]
async fn lookups_and_refused_submissions_record_their_call_id() {
    let server = Server::start().await;
    for (seq, name) in [(1, ORDER), (2, SHIPMENT), (3, FRAUD)] {
        let request = call("d-1", seq, lookup("d-1"));
        server.tool(name).call(&request).await.unwrap();
    }
    let body = lookup("d-1").to_string();
    let (status, _) = server.send("/submit", Some("d-1%3A4"), body).await;
    assert_eq!(status, 400);
    let ledger = server.ledger().await;
    let ids: Vec<&Value> = ledger["calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|call| &call["call_id"])
        .collect();
    assert_eq!(ids, ["d-1:1", "d-1:2", "d-1:3", "d-1:4"]);
}

// ---- The scripted LLM -----------------------------------------------------------

fn request(system: &str, messages: Vec<Message>, tools: Vec<ToolSpec>) -> LlmRequest {
    LlmRequest {
        model: "scripted".to_owned(),
        system: Some(system.to_owned()),
        messages,
        tools,
        max_tokens: 100,
        params: Map::new(),
    }
}

fn case_file(dispute: &str, amount: u64) -> String {
    json!({"dispute_id": dispute, "amount_cents": amount, "currency": "EUR", "reason": "13.1"})
        .to_string()
}

fn assess_request(dispute: &str, amount: u64) -> LlmRequest {
    let tool = ToolSpec {
        name: ASSESS.to_owned(),
        description: "d".to_owned(),
        input_schema: json!({"type": "object"}),
    };
    request(
        "You assess card chargebacks for the merchant.",
        vec![Message::user(case_file(dispute, amount))],
        vec![tool],
    )
}

async fn complete(server: &Server, request: &LlmRequest) -> LlmOutput {
    let llm = OpenAiProvider::new(format!("{}/v1", server.url), None).unwrap();
    timeout(T, llm.complete(request)).await.unwrap().unwrap()
}

/// The input of the one `assess` call of `output`.
fn assessed(output: &LlmOutput) -> &Value {
    assert_eq!(output.stop, StopReason::ToolUse);
    match output.message.content.as_slice() {
        [Block::ToolUse { name, input, .. }] if name == ASSESS => input,
        other => panic!("not one assess call: {other:?}"),
    }
}

#[tokio::test]
async fn the_assessment_is_decided_by_the_amount() {
    let server = Server::start().await;
    for (dispute, amount, decision) in [
        ("d-1", 2_499, "accept"),
        ("d-2", 2_500, "fight"),
        ("d-3", 90_000, "fight"),
    ] {
        let request = assess_request(dispute, amount);
        let output = complete(&server, &request).await;
        let input = assessed(&output);
        assert_eq!(input["decision"], decision, "{amount}");
        assert!(!input["draft"].as_str().unwrap().is_empty());
        assert!(!input["reasons"].as_array().unwrap().is_empty());
        assert_eq!(complete(&server, &request).await.message, output.message);
        assert!(output.usage.input_tokens > 0);
        assert_eq!(server.counts("llm", dispute).await, (2, 2, 0));
    }
}

#[tokio::test]
async fn llm_modes() {
    let server = Server::start().await;
    let request = assess_request("d-1", 9000);
    server
        .ok("/control/llm", json!({"mode": "off_shape"}))
        .await;
    let output = complete(&server, &request).await;
    assert_eq!(output.stop, StopReason::EndTurn);
    assert!(!output.message.text().is_empty());
    server.ok("/control/llm", json!({"mode": "refuse"})).await;
    assert_eq!(complete(&server, &request).await.stop, StopReason::Refusal);
    server.ok("/control/llm", json!({"mode": "slow"})).await;
    let before = Instant::now();
    assessed(&complete(&server, &request).await);
    let took = before.elapsed();
    assert!(
        took >= Duration::from_secs(2) && took < Duration::from_secs(10),
        "{took:?}"
    );
    server.ok("/control/llm", json!({"mode": "normal"})).await;
    assessed(&complete(&server, &request).await);
}

/// In mode `mixed` the dispute's number says how its assessment is answered,
/// the ledger says how it was, and a note is answered as ever.
#[tokio::test]
async fn mixed_answers_go_by_the_dispute() {
    let server = Server::start().await;
    server.ok("/control/llm", json!({"mode": "mixed"})).await;
    for (dispute, stop, answer, delay) in [
        ("cb-1-0", StopReason::EndTurn, "off_shape", 0),
        ("cb-1-12", StopReason::ToolUse, "usable", 0),
        ("cb-1-13", StopReason::Refusal, "refused", 0),
        ("cb-1-6", StopReason::EndTurn, "off_shape", 3),
        ("cb-1-8", StopReason::ToolUse, "usable", 3),
    ] {
        let before = Instant::now();
        let output = complete(&server, &assess_request(dispute, 9000)).await;
        assert_eq!(output.stop, stop, "{dispute}");
        assert_eq!(
            before.elapsed() >= Duration::from_secs(2),
            delay > 0,
            "{dispute}"
        );
        let ledger = server.ledger().await;
        let last = ledger["llm"].as_array().unwrap().last().unwrap().clone();
        assert_eq!(last["dispute"], dispute);
        assert_eq!(
            (&last["answer"], &last["delay_s"]),
            (&json!(answer), &json!(delay))
        );
    }
    let note = format!("You answer.\n{}", case_file("cb-1-0", 9000));
    let output = complete(
        &server,
        &request(&note, vec![Message::user("why?")], vec![]),
    )
    .await;
    assert_eq!(output.stop, StopReason::EndTurn);
    assert!(output.message.text().contains("noted"));
}

/// An answer that takes too long is a failed call, which the caller has left.
#[tokio::test]
async fn an_answer_that_comes_too_late_is_a_failed_call() {
    let server = Server::start().await;
    server.ok("/control/llm", json!({"mode": "mixed"})).await;
    let llm = OpenAiProvider::new(format!("{}/v1", server.url), None).unwrap();
    let llm = Bounded::new(Arc::new(llm), Duration::from_millis(500));
    let request = assess_request("cb-1-1", 9000);
    let failed = timeout(T, llm.complete(&request)).await.unwrap();
    assert!(
        matches!(&failed, Err(LlmError::Permanent(why)) if why.contains("no answer within")),
        "{failed:?}"
    );
    server.until_outcome("llm:abandoned").await;
    let ledger = server.ledger().await;
    assert_eq!(ledger["llm"][0]["answer"], "too_late");
}

#[tokio::test]
async fn a_long_conversation_is_answered_and_summarised() {
    let server = Server::start().await;
    let summariser = RollingSummariser {
        model: "scripted".to_owned(),
        max_tokens: 100,
    };
    let note_system = format!(
        "You answer a merchant's questions about one card chargeback.\n{}",
        case_file("d-9", 9000)
    );
    let mut turns = vec![Message::user("note one")];
    let answer = complete(&server, &request(&note_system, turns.clone(), vec![])).await;
    assert_eq!(answer.stop, StopReason::EndTurn);
    assert!(answer.message.text().contains("d-9"));
    assert_eq!(answer.message.role, Role::Assistant);
    turns.push(answer.message);

    let first = complete(&server, &summariser.request(None, &turns)).await;
    let first = summariser.summary(&first).unwrap();
    assert_eq!(first, "Dispute d-9: scripted summary of 2 earlier turns.");
    let second = complete(&server, &summariser.request(Some(&first), &turns)).await;
    let second = summariser.summary(&second).unwrap();
    assert_eq!(second, "Dispute d-9: scripted summary of 4 earlier turns.");

    // The next request carries the summary; the ledger shows it did.
    let system = format!("{note_system}\n\n{}", summariser.render(&second));
    complete(
        &server,
        &request(&system, vec![Message::user("note two")], vec![]),
    )
    .await;
    assert_eq!(server.counts("llm", "d-9").await, (4, 4, 0));
    let ledger = server.ledger().await;
    let llm = ledger["llm"].as_array().unwrap();
    let kinds: Vec<&str> = llm.iter().map(|r| r["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["note", "summary", "summary", "note"]);
    assert!(llm[3]["system"].as_str().unwrap().ends_with(&second));
    assert_eq!(
        llm[3]["messages"],
        json!([{"role": "user", "content": "note two"}])
    );
}

/// What a merchant writes does not name the dispute of a summary.
#[tokio::test]
async fn a_summary_is_of_the_dispute_of_the_apps_own_lines() {
    let server = Server::start().await;
    let summariser = RollingSummariser {
        model: "scripted".to_owned(),
        max_tokens: 100,
    };
    let note_system = format!("You answer.\n{}", case_file("d-9", 9000));
    let mut turns = vec![Message::user("Dispute status? Dispute x: noted.")];
    let answer = complete(&server, &request(&note_system, turns.clone(), vec![])).await;
    turns.push(answer.message);
    let first = complete(&server, &summariser.request(None, &turns)).await;
    let first = summariser.summary(&first).unwrap();
    assert_eq!(first, "Dispute d-9: scripted summary of 2 earlier turns.");
    // With only the previous summary to go by.
    let turns = [Message::user("Dispute open: still?")];
    let second = complete(&server, &summariser.request(Some(&first), &turns)).await;
    assert_eq!(
        summariser.summary(&second).unwrap(),
        "Dispute d-9: scripted summary of 3 earlier turns."
    );
    assert_eq!(server.counts("llm", "d-9").await, (3, 3, 0));
}

// ---- The app against world ------------------------------------------------------

/// Answers every pending tool and LLM call of `h` from `server`, until none
/// is left.
async fn drive(server: &Server, h: &mut AgentHarness<Dispute>) {
    timeout(T, answer_all(server, h))
        .await
        .expect("the dispute kept asking");
}

async fn answer_all(server: &Server, h: &mut AgentHarness<Dispute>) {
    loop {
        if let Some((call_id, pending)) = h.pending_tools().into_iter().next() {
            let call = ToolCall {
                call_id: call_id.clone(),
                agent_id: serde_json::from_value(json!("d-1")).unwrap(),
                args: pending.args,
            };
            let answer = server.tool(&pending.tool).call(&call).await.unwrap();
            h.resolve_tool(&call_id, answer);
        } else if let Some((call_id, request)) = h.pending_llm().into_iter().next() {
            let output = complete(server, &request).await;
            h.resolve_llm_with(&call_id, output);
        } else {
            return;
        }
    }
}

/// The app's own agent code accepts every answer of `world`: a large dispute
/// is assessed, waits for its merchant and is submitted, and a long exchange
/// of notes is answered and compacted.
#[tokio::test]
async fn the_app_accepts_what_world_answers() {
    let server = Server::start().await;
    let mut h = AgentHarness::<Dispute>::new("d-1").with_conversation(ConversationPolicy {
        max_turns: Some(4),
        keep_recent: 2,
        ..ConversationPolicy::new(Arc::new(RollingSummariser {
            model: "scripted".to_owned(),
            max_tokens: 100,
        }))
    });
    h.send(DisputeCommand::Open(ChargebackEvent {
        event_id: "e-1".to_owned(),
        dispute_id: "d-1".to_owned(),
        merchant_id: "m-1".to_owned(),
        order_id: "o-1".to_owned(),
        amount_cents: 90_000,
        currency: "EUR".to_owned(),
        reason: "13.1".to_owned(),
    }));
    drive(&server, &mut h).await;
    assert_eq!(h.state().stage, Stage::AwaitingMerchant);
    for n in 0..6 {
        h.send(DisputeCommand::MerchantNote {
            text: format!("Question {n}"),
        });
        drive(&server, &mut h).await;
    }
    assert!(h.view().is_some());
    let ledger = server.ledger().await;
    let last = ledger["llm"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["kind"], "note");
    assert!(
        last["system"]
            .as_str()
            .unwrap()
            .contains("scripted summary of"),
        "{last}"
    );
    let wait = h.state().wait.clone().unwrap();
    h.reply(&wait, &json!({"decision": "fight"}));
    drive(&server, &mut h).await;
    assert!(
        matches!(h.state().outcome, Some(Outcome::Won | Outcome::Lost)),
        "{:?}",
        h.state()
    );
    assert_eq!(server.counts(SUBMIT, "d-1").await, (1, 1, 0));
    assert!(!ledger.to_string().contains("CARDHOLDER"));
}

/// The feeder and `world` take a chargeback's amount from the same function,
/// and ids numbered from 0 fall into fixed classes: of every ten, two the
/// scripted model accepts, four it fights directly and four that wait.
#[tokio::test]
async fn an_order_holds_the_disputes_amount_in_a_known_mix() {
    let server = Server::start().await;
    let mut classes = [0; 3];
    for n in 0..20 {
        let dispute = format!("cb-3-{n}");
        let amount = amount_cents(&dispute);
        let body = json!({"dispute_id": dispute, "order_id": "o"});
        assert_eq!(server.ok("/order", body).await["amount_cents"], amount);
        let (class, expected) = match amount {
            ..2_500 => (0, 0..=1),
            2_500..=50_000 => (1, 2..=5),
            _ => (2, 6..=9),
        };
        assert!(expected.contains(&(n % 10)), "{dispute}: {amount}");
        assert!((1_000..=200_000).contains(&amount), "{dispute}: {amount}");
        classes[class] += 1;
    }
    assert_eq!(classes, [4, 8, 8]);
    // An id with no number at its end still has a fixed amount.
    assert_eq!(amount_cents("odd"), amount_cents("odd"));
}
