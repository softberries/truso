//! The naive service: what it counts, what it calls outside, and that its
//! PostgreSQL row outlives the process.

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json};
use axum::routing::post;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::OnceCell;
use truso_bench::naive::{self, State};
use truso_bench::stub::{self, Ledger};
use truso_testkit::PostgresFixture;

static POSTGRES: OnceCell<PostgresFixture> = OnceCell::const_new();

async fn postgres() -> &'static PostgresFixture {
    POSTGRES.get_or_init(PostgresFixture::start).await
}

/// A PostgreSQL state with a table of its own.
async fn fresh_table() -> State {
    let fixture = postgres().await;
    State::Postgres {
        url: fixture.url().to_owned(),
        table: fixture.unique_name("naive"),
    }
}

fn http() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

/// A naive service or a stub on a port of its own.
struct Server {
    base: String,
    client: reqwest::Client,
}

impl Server {
    fn at(addr: &str) -> Server {
        Server {
            base: format!("http://{addr}"),
            client: http(),
        }
    }

    async fn naive(state: State, stub_url: Option<String>) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Server::at(&listener.local_addr().unwrap().to_string());
        tokio::spawn(naive::serve(listener, state, stub_url));
        server
    }

    async fn stub() -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Server::at(&listener.local_addr().unwrap().to_string());
        tokio::spawn(stub::serve(listener, Duration::ZERO));
        server
    }

    async fn post_raw(&self, path: &str, body: &str) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .body(body.to_owned())
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or_default())
    }

    async fn run(&self, id: &str, kind: &str, marker: &str) -> (u16, Value) {
        let body = json!({"marker": marker}).to_string();
        self.post_raw(&format!("/agents/{id}/{kind}"), &body).await
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let response = self
            .client
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or_default())
    }

    async fn value(&self, id: &str) -> i64 {
        let (status, body) = self.get(&format!("/agents/{id}")).await;
        assert_eq!(status, 200);
        body["value"].as_i64().unwrap()
    }

    async fn ledger(&self) -> Ledger {
        serde_json::from_value(self.get("/ledger").await.1).unwrap()
    }
}

/// The address of a port nothing listens on.
async fn dead_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

async fn steps_count_up(state: State) {
    let service = Server::naive(state, None).await;
    assert_eq!(service.value("a").await, 0);
    for n in 1..=3 {
        let marker = format!("m{n}");
        let answer = service.run("a", "step", &marker).await;
        assert_eq!(answer, (200, json!({"marker": marker, "value": n})));
    }
    assert_eq!(service.value("a").await, 3);
    assert_eq!(service.value("b").await, 0);
    assert_eq!(service.get("/healthz").await.0, 200);
}

async fn concurrent_steps_are_all_counted(state: State) {
    let service = Arc::new(Server::naive(state, None).await);
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..100 {
        let service = service.clone();
        tasks.spawn(async move {
            let (status, body) = service.run("a", "step", &format!("m{i}")).await;
            assert_eq!(status, 200);
            body["value"].as_i64().unwrap()
        });
    }
    let mut values = tasks.join_all().await;
    values.sort_unstable();
    assert_eq!(values, (1..=100).collect::<Vec<_>>());
    assert_eq!(service.value("a").await, 100);
}

async fn outside_calls_reach_the_stub(state: State) {
    let stub = Server::stub().await;
    // A trailing slash on the stub's URL is accepted.
    let service = Server::naive(state, Some(format!("{}/", stub.base))).await;
    let answer = service.run("a", "flow", "f").await;
    assert_eq!(answer, (200, json!({"marker": "f", "value": 1})));
    let ledger = stub.ledger().await;
    assert_eq!(
        ledger.llm,
        [("f 1".to_owned(), 1), ("f 2".to_owned(), 1)].into()
    );
    assert_eq!(ledger.tool_requests, [("f".to_owned(), 1)].into());
    assert_eq!(ledger.tool_effects, [("f".to_owned(), 1)].into());

    let answer = service.run("a", "ask", "q").await;
    assert_eq!(answer, (200, json!({"marker": "q", "value": 2})));
    let ledger = stub.ledger().await;
    assert_eq!(ledger.llm["q 1"], 1);
    assert_eq!(ledger.tool_requests.len(), 1);
    assert_eq!(service.value("a").await, 2);
}

async fn a_stub_that_is_down_changes_nothing(state: State) {
    let service = Server::naive(state, Some(dead_url().await)).await;
    assert_eq!(service.run("a", "step", "s").await.0, 200);
    for kind in ["ask", "flow"] {
        assert_eq!(service.run("a", kind, "m").await.0, 502, "{kind}");
        assert_eq!(service.value("a").await, 1, "{kind}");
    }
}

#[tokio::test]
async fn memory_steps_count_up() {
    steps_count_up(State::Memory).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_concurrent_steps_are_all_counted() {
    concurrent_steps_are_all_counted(State::Memory).await;
}

#[tokio::test]
async fn memory_outside_calls_reach_the_stub() {
    outside_calls_reach_the_stub(State::Memory).await;
}

#[tokio::test]
async fn memory_a_stub_that_is_down_changes_nothing() {
    a_stub_that_is_down_changes_nothing(State::Memory).await;
}

#[tokio::test]
async fn postgres_steps_count_up() {
    steps_count_up(fresh_table().await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_concurrent_steps_are_all_counted() {
    concurrent_steps_are_all_counted(fresh_table().await).await;
}

#[tokio::test]
async fn postgres_outside_calls_reach_the_stub() {
    outside_calls_reach_the_stub(fresh_table().await).await;
}

#[tokio::test]
async fn postgres_a_stub_that_is_down_changes_nothing() {
    a_stub_that_is_down_changes_nothing(fresh_table().await).await;
}

/// What a recording stand-in saw: each call, and whether it carried an
/// `Idempotency-Key`.
type Calls = Arc<Mutex<Vec<(&'static str, bool)>>>;

/// A stand-in whose call number `failing` (from 0) answers `500`.
async fn recording_stub(failing: Option<usize>) -> (String, Calls) {
    let calls = Calls::default();
    let record = |name: &'static str, calls: Calls| {
        move |headers: HeaderMap| async move {
            let mut calls = calls.lock().unwrap();
            calls.push((name, headers.contains_key("Idempotency-Key")));
            if failing == Some(calls.len() - 1) {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            Json(json!({"choices": [{"message": {"content": "ok"}}]})).into_response()
        }
    };
    let router = Router::new()
        .route("/v1/chat/completions", post(record("llm", calls.clone())))
        .route("/tool/charge", post(record("tool", calls.clone())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await });
    (url, calls)
}

#[tokio::test]
async fn a_flow_calls_in_order_and_sends_no_idempotency_key() {
    let (url, calls) = recording_stub(None).await;
    let service = Server::naive(State::Memory, Some(url)).await;
    assert_eq!(service.run("a", "flow", "f").await.0, 200);
    assert_eq!(
        *calls.lock().unwrap(),
        [("llm", false), ("tool", false), ("llm", false)]
    );
}

#[tokio::test]
async fn a_failed_call_ends_the_flow_without_an_update() {
    for failing in 0..3 {
        let (url, calls) = recording_stub(Some(failing)).await;
        let service = Server::naive(State::Memory, Some(url)).await;
        assert_eq!(service.run("a", "flow", "f").await.0, 502, "{failing}");
        assert_eq!(calls.lock().unwrap().len(), failing + 1);
        assert_eq!(service.value("a").await, 0, "{failing}");
    }
}

#[tokio::test]
async fn an_unusable_request_is_refused_and_changes_nothing() {
    let (url, calls) = recording_stub(None).await;
    let service = Server::naive(State::Memory, Some(url)).await;
    for body in [
        "not json",
        "{}",
        r#"{"marker":7}"#,
        r#"{"marker":""}"#,
        r#"{"marker":"a b"}"#,
        r#"{"marker":"a\n"}"#,
    ] {
        for kind in ["step", "ask", "flow"] {
            let (status, _) = service.post_raw(&format!("/agents/a/{kind}"), body).await;
            assert_eq!(status, 400, "{kind} {body}");
        }
    }
    // PostgreSQL text holds no NUL, so neither store takes one in an id.
    assert_eq!(service.run("a%00", "step", "m").await.0, 400);
    assert_eq!(service.value("a").await, 0);
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_unsafe_table_name_is_refused() {
    let fixture = postgres().await;
    let long = "t".repeat(64);
    for table in ["a\"b", "", "A", "a b", "a;drop", long.as_str()] {
        let state = State::Postgres {
            url: fixture.url().to_owned(),
            table: table.to_owned(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let served =
            tokio::time::timeout(Duration::from_secs(10), naive::serve(listener, state, None))
                .await
                .expect("the service started");
        let error = served.expect_err("the name was accepted").to_string();
        assert!(error.contains("table name"), "{error}");
    }
}

/// Kills the child process when the test ends, however it ends.
struct Reap(Child);

impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts `bench-naive` on `table` and waits for its address.
async fn spawn_binary(url: &str, table: &str) -> (Reap, Server) {
    let mut child = Reap(
        Command::new(env!("CARGO_BIN_EXE_bench-naive"))
            .args(["--listen", "127.0.0.1:0", "--state", "postgres"])
            .args(["--postgres-url", url, "--table", table])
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
    (child, Server::at(addr))
}

#[tokio::test]
async fn a_restarted_service_keeps_the_value() {
    let fixture = postgres().await;
    let table = fixture.unique_name("naive");
    let (first, service) = spawn_binary(fixture.url(), &table).await;
    for _ in 0..2 {
        assert_eq!(service.run("a", "step", "m").await.0, 200);
    }
    // SIGKILL: nothing is flushed or closed on the way out.
    drop(first);
    let (_second, service) = spawn_binary(fixture.url(), &table).await;
    assert_eq!(service.value("a").await, 2);
    assert_eq!(service.run("a", "step", "m").await.1["value"], 3);
}

#[tokio::test]
async fn a_failed_statement_is_logged_by_its_code_without_the_url() {
    let fixture = postgres().await;
    let table = fixture.unique_name("naive");
    let mut child = Reap(
        Command::new(env!("CARGO_BIN_EXE_bench-naive"))
            .args(["--listen", "127.0.0.1:0", "--state", "postgres"])
            .args(["--postgres-url", fixture.url(), "--table", &table])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let (stdout, stderr) = (child.0.stdout.take(), child.0.stderr.take());
    let line = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        let mut stdout = BufReader::new(stdout.unwrap());
        stdout.read_line(&mut line).unwrap();
        line
    });
    let line = line.await.unwrap();
    let service = Server::at(line.trim_end().strip_prefix("listening ").unwrap());
    fixture.psql(&format!("DROP TABLE \"{table}\""), &[]);
    assert_eq!(service.run("secret-agent", "step", "m").await.0, 500);
    drop(child);
    let mut logged = String::new();
    stderr.unwrap().read_to_string(&mut logged).unwrap();
    // `undefined_table`
    assert!(logged.contains("42P01"), "{logged}");
    for private in ["postgres://", "secret-agent", &table] {
        assert!(!logged.contains(private), "{private} in {logged}");
    }
}
