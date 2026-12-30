//! The stub: its ledger, its tool's idempotency, and that Truso's own OpenAI
//! provider and HTTP tool accept what it answers.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::net::TcpListener;
use truso_bench::stub::{self, Ledger};
use truso_core::{AgentId, Block, CallId, LlmRequest};
use truso_effects::{HttpTool, LlmProvider, OpenAiProvider, Semantics, Tool, ToolCall};

/// A stub on a port of its own, and a client for it.
struct Stub {
    base: String,
    client: reqwest::Client,
}

impl Stub {
    async fn start(llm_delay: Duration) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(stub::serve(listener, llm_delay));
        Stub {
            base,
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
        }
    }

    async fn post(&self, path: &str, key: Option<&str>, body: &str) -> (u16, String) {
        let mut request = self
            .client
            .post(format!("{}{path}", self.base))
            .header("Content-Type", "application/json")
            .body(body.to_owned());
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        let response = request.send().await.unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    async fn llm(&self, text: &str) -> (u16, String) {
        let body = json!({"model": "m", "messages": [{"role": "user", "content": text}]});
        self.post("/v1/chat/completions", None, &body.to_string())
            .await
    }

    async fn charge(&self, key: Option<&str>, marker: &str) -> (u16, String) {
        let body = json!({"marker": marker});
        self.post("/tool/charge", key, &body.to_string()).await
    }

    async fn ledger(&self) -> Ledger {
        let response = self
            .client
            .get(format!("{}/ledger", self.base))
            .send()
            .await
            .unwrap();
        serde_json::from_str(&response.text().await.unwrap()).unwrap()
    }
}

#[tokio::test]
async fn llm_requests_of_one_marker_and_position_are_counted() {
    let stub = Stub::start(Duration::ZERO).await;
    for _ in 0..2 {
        let (status, body) = stub.llm("bench a1 3").await;
        assert_eq!(status, 200);
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["choices"][0]["message"]["content"], "ok a1 3");
    }
    stub.llm("bench a1 4").await;
    let ledger = stub.ledger().await;
    assert_eq!(ledger.llm["a1 3"], 2);
    assert_eq!(ledger.llm["a1 4"], 1);
}

#[tokio::test]
async fn the_last_user_message_names_the_request() {
    let stub = Stub::start(Duration::ZERO).await;
    let body = json!({"model": "m", "messages": [
        {"role": "system", "content": "s"},
        {"role": "user", "content": "bench a1 1"},
        {"role": "assistant", "content": "ok a1 1"},
        {"role": "user", "content": "bench a1 2"},
        {"role": "assistant", "content": "thinking"},
    ]});
    let (status, _) = stub
        .post("/v1/chat/completions", None, &body.to_string())
        .await;
    assert_eq!(status, 200);
    assert_eq!(stub.ledger().await.llm.keys().collect::<Vec<_>>(), ["a1 2"]);
}

#[tokio::test]
async fn the_llm_delay_is_honoured() {
    let delay = Duration::from_millis(300);
    let slow = Stub::start(delay).await;
    let started = Instant::now();
    slow.llm("bench a 1").await;
    assert!(started.elapsed() >= delay);

    let fast = Stub::start(Duration::ZERO).await;
    let started = Instant::now();
    fast.llm("bench a 1").await;
    assert!(started.elapsed() < delay);
}

/// A delay of 0 must not wait for tokio's next timer tick, which would add
/// about a millisecond to every LLM call. The chat route is compared with
/// `/healthz`, which never waits: the requests of the two alternate, so a busy
/// machine slows both, and the medians ignore the odd stall. The bound of
/// 0.7 ms is above what parsing and answering add and below what a tick adds.
#[tokio::test]
async fn a_delay_of_zero_adds_no_wait() {
    let stub = Stub::start(Duration::ZERO).await;
    let mut chat = Vec::new();
    let mut health = Vec::new();
    for _ in 0..200 {
        let started = Instant::now();
        assert_eq!(stub.llm("bench a 1").await.0, 200);
        chat.push(started.elapsed());

        let started = Instant::now();
        let response = stub
            .client
            .get(format!("{}/healthz", stub.base))
            .send()
            .await
            .unwrap();
        response.bytes().await.unwrap();
        health.push(started.elapsed());
    }
    chat.sort();
    health.sort();
    let (chat, health) = (chat[100], health[100]);
    assert!(
        chat < health + Duration::from_micros(700),
        "chat p50 {chat:?}, healthz p50 {health:?}"
    );
}

#[tokio::test]
async fn an_empty_idempotency_key_is_refused_and_changes_nothing() {
    let stub = Stub::start(Duration::ZERO).await;
    assert_eq!(stub.charge(Some(""), "a").await.0, 400);
    assert_eq!(stub.ledger().await, Ledger::default());
}

#[tokio::test]
async fn a_request_whose_caller_leaves_during_the_delay_is_counted() {
    let stub = Stub::start(Duration::from_secs(60)).await;
    let request = stub.llm("bench gone 1");
    assert!(
        tokio::time::timeout(Duration::from_millis(500), request)
            .await
            .is_err()
    );
    assert_eq!(stub.ledger().await.llm["gone 1"], 1);
}

#[tokio::test]
async fn a_repeated_key_answers_the_stored_result_and_does_nothing() {
    let stub = Stub::start(Duration::ZERO).await;
    let first = stub.charge(Some("k:1"), "a").await;
    let second = stub.charge(Some("k:1"), "a").await;
    assert_eq!(first.0, 200);
    assert_eq!(first, second);
    let ledger = stub.ledger().await;
    assert_eq!(ledger.tool_requests["a"], 2);
    assert_eq!(ledger.tool_effects["a"], 1);
}

#[tokio::test]
async fn without_a_key_every_request_carries_out_the_effect() {
    let stub = Stub::start(Duration::ZERO).await;
    stub.charge(None, "a").await;
    stub.charge(None, "a").await;
    let ledger = stub.ledger().await;
    assert_eq!(ledger.tool_requests["a"], 2);
    assert_eq!(ledger.tool_effects["a"], 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ledger_holds_under_concurrent_requests() {
    let stub = std::sync::Arc::new(Stub::start(Duration::from_millis(50)).await);
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..300 {
        let stub = stub.clone();
        tasks.spawn(async move {
            // Ten keys, thirty requests each.
            assert_eq!(stub.charge(Some(&format!("k{}", i % 10)), "c").await.0, 200);
            assert_eq!(stub.llm("bench c 1").await.0, 200);
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    let ledger = stub.ledger().await;
    assert_eq!(ledger.llm["c 1"], 300);
    assert_eq!(ledger.tool_requests["c"], 300);
    assert_eq!(ledger.tool_effects["c"], 10);
}

#[tokio::test]
async fn reset_empties_the_ledger_and_forgets_keys() {
    let stub = Stub::start(Duration::ZERO).await;
    stub.llm("bench a 1").await;
    stub.charge(Some("k"), "a").await;
    assert_eq!(stub.post("/reset", None, "").await.0, 200);
    assert_eq!(stub.ledger().await, Ledger::default());
    stub.charge(Some("k"), "a").await;
    assert_eq!(stub.ledger().await.tool_effects["a"], 1);
}

#[tokio::test]
async fn a_malformed_body_is_refused_and_changes_nothing() {
    let stub = Stub::start(Duration::ZERO).await;
    for body in [
        "not json",
        "{}",
        r#"{"model":"m","messages":[]}"#,
        r#"{"messages":[{"role":"user","content":"bench a 1"}]}"#,
        r#"{"model":"m","messages":[{"role":"user","content":"hello"}]}"#,
        r#"{"model":"m","messages":[{"role":"user","content":"bench a"}]}"#,
        r#"{"model":"m","messages":[{"role":"user","content":"bench a 1 2"}]}"#,
    ] {
        let (status, _) = stub.post("/v1/chat/completions", None, body).await;
        assert_eq!(status, 400, "{body}");
    }
    for body in ["not json", "{}", r#"{"marker":7}"#, r#"{"marker":""}"#] {
        let (status, _) = stub.post("/tool/charge", Some("k"), body).await;
        assert_eq!(status, 400, "{body}");
    }
    assert_eq!(stub.ledger().await, Ledger::default());
    // The refused requests did not take the key.
    stub.charge(Some("k"), "a").await;
    assert_eq!(stub.ledger().await.tool_effects["a"], 1);
}

#[tokio::test]
async fn trusos_openai_provider_accepts_the_answer() {
    let stub = Stub::start(Duration::ZERO).await;
    let provider = OpenAiProvider::new(format!("{}/v1", stub.base), None).unwrap();
    let request = LlmRequest::prompt("m", "bench a 1", 16);
    let output = provider.complete(&request).await.unwrap();
    assert!(
        matches!(&output.message.content[..], [Block::Text { text }] if text == "ok a 1"),
        "{output:?}"
    );
    assert_eq!(stub.ledger().await.llm["a 1"], 1);
}

#[tokio::test]
async fn trusos_http_tool_is_deduplicated_by_its_call_id() {
    let stub = Stub::start(Duration::ZERO).await;
    let tool = HttpTool::new(
        "charge",
        format!("{}/tool/charge", stub.base),
        Semantics::Idempotent,
        json!({"type": "object"}),
    )
    .unwrap();
    // An agent id that the header carries percent-encoded.
    let agent_id: AgentId = serde_json::from_value(json!("zamówienie-7")).unwrap();
    let call = ToolCall {
        call_id: CallId::derive(&agent_id, 1),
        agent_id,
        args: json!({"marker": "a"}),
    };
    let first = tool.call(&call).await.unwrap();
    let second = tool.call(&call).await.unwrap();
    assert_eq!(first, second);
    let ledger = stub.ledger().await;
    assert_eq!(ledger.tool_requests["a"], 2);
    assert_eq!(ledger.tool_effects["a"], 1);
}

/// Kills the child process when the test ends, however it ends.
struct Reap(Child);

impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn the_binary_prints_its_address_and_serves() {
    let mut child = Reap(
        Command::new(env!("CARGO_BIN_EXE_bench-stub"))
            .args(["--listen", "127.0.0.1:0", "--llm-delay-ms", "0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let read = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        line
    });
    let line = tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .unwrap()
        .unwrap();
    let addr = line.trim_end().strip_prefix("listening ").unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let health = client
        .get(format!("http://{addr}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status().as_u16(), 200);
}
