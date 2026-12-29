//! The environment binary, driven as an SDK's tests drive it, on the storage
//! of `TRUSO_TEST_STORAGE`.

use std::net::{SocketAddr, TcpListener};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use reqwest::{Client, Method, RequestBuilder};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_testkit::free_address;

/// Upper bound on any wait for the environment.
const T: Duration = Duration::from_secs(150);

const ADD_2: &str = r#"{"Add":{"amount":2}}"#;

/// A running environment, killed when dropped.
struct Env {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: Lines<BufReader<ChildStdout>>,
    stderr: JoinHandle<String>,
    address: SocketAddr,
    ready: Value,
    client: Client,
}

impl Env {
    /// Starts one and reads its ready line.
    async fn start() -> Env {
        let address = free_address();
        let mut child = Command::new(env!("CARGO_BIN_EXE_truso-sdk-env"))
            .args(["--listen", &address.to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut errors = child.stderr.take().unwrap();
        let stderr = tokio::spawn(async move {
            let mut all = String::new();
            errors.read_to_string(&mut all).await.unwrap();
            all
        });
        let mut env = Env {
            stdin: child.stdin.take(),
            stdout: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
            stderr,
            address,
            ready: Value::Null,
            client: Client::builder().no_proxy().build().unwrap(),
        };
        env.ready = env.line().await.expect("no ready line");
        env
    }

    /// The next line of stdout, which must be JSON; `None` at its end.
    async fn line(&mut self) -> Option<Value> {
        let read = timeout(T, self.stdout.next_line()).await;
        let line = read.expect("no line in time").unwrap()?;
        Some(serde_json::from_str(&line).expect("a line of stdout is not JSON"))
    }

    /// Writes `command` and returns the line that answers it.
    async fn tell(&mut self, command: &str) -> Value {
        let stdin = self.stdin.as_mut().unwrap();
        let line = format!("{command}\n");
        stdin.write_all(line.as_bytes()).await.unwrap();
        stdin.flush().await.unwrap();
        self.line().await.expect("no answer")
    }

    fn token(&self, name: &str) -> &str {
        self.ready["tokens"][name].as_str().unwrap()
    }

    fn name(&self, key: &str) -> &str {
        self.ready["types"][key].as_str().unwrap()
    }

    fn request(&self, method: Method, path: &str, token: &str) -> RequestBuilder {
        let url = format!("http://{}{path}", self.address);
        let request = self.client.request(method, url).timeout(T);
        request.bearer_auth(self.token(token))
    }

    /// The status of `GET /readyz`, or `None` if there is no connection.
    async fn readyz(&self) -> Option<u16> {
        let url = format!("http://{}/readyz", self.address);
        match self.client.get(url).timeout(T).send().await {
            Ok(response) => Some(response.status().as_u16()),
            Err(e) => {
                assert!(e.is_connect(), "{e}");
                None
            }
        }
    }

    /// Sends the counter `a` an `Add` and waits for `wait`, unless empty.
    async fn add(&self, wait: &str) -> (u16, Value) {
        let mut path = format!("/v1/types/{}/agents/a/commands", self.name("counter"));
        if !wait.is_empty() {
            path += &format!("?wait={wait}&timeout_ms=120000");
        }
        let request = self.request(Method::POST, &path, "all");
        let request = request.header("content-type", "application/json");
        answer(request.body(ADD_2)).await
    }

    /// The outputs listed of the counter `a`.
    async fn outputs(&self) -> Vec<Value> {
        let path = format!("/v1/types/{}/agents/a/outputs", self.name("counter"));
        let (status, body) = answer(self.request(Method::GET, &path, "reader")).await;
        assert_eq!(status, 200, "{body}");
        body["items"].as_array().unwrap().clone()
    }

    /// Waits at most 30 s for the process to end; its stderr. Nothing more may
    /// be on stdout.
    async fn end(mut self) -> (ExitStatus, String) {
        // Stdout ends with the process, so the bound covers both.
        let ended = async {
            assert_eq!(self.line().await, None);
            self.child.wait().await.unwrap()
        };
        let status = timeout(Duration::from_secs(30), ended).await;
        let status = status.expect("did not exit in time");
        (status, self.stderr.await.unwrap())
    }
}

/// The status and body of the answer to `request`.
async fn answer(request: RequestBuilder) -> (u16, Value) {
    let response = request.send().await.expect("no answer");
    let status = response.status().as_u16();
    let body = response.bytes().await.expect("no body");
    (status, serde_json::from_slice(&body).expect("not JSON"))
}

#[tokio::test]
async fn ready_line_names_types_and_tokens() {
    let env = Env::start().await;
    assert_eq!(env.ready["event"], "ready");
    assert_eq!(env.ready["base_url"], format!("http://{}", env.address));
    let keys = |field: &str| -> Vec<String> {
        let map = env.ready[field].as_object().unwrap();
        map.keys().cloned().collect()
    };
    assert_eq!(keys("types"), ["clerk", "counter", "idle", "sealed"]);
    assert_eq!(keys("tokens"), ["all", "elsewhere", "reader", "sender"]);
    assert_eq!(env.readyz().await, Some(200));

    // What each token may do, and which types a node runs.
    let outputs = |key: &str| format!("/v1/types/{}/agents/a/outputs", env.name(key));
    for key in ["counter", "sealed", "clerk", "idle"] {
        for (token, expected) in [
            ("all", 200),
            ("reader", 200),
            ("sender", 403),
            ("elsewhere", 403),
        ] {
            let request = env.request(Method::GET, &outputs(key), token);
            assert_eq!(answer(request).await.0, expected, "{key} {token}");
        }
    }
    let commands = |key: &str| {
        let path = format!(
            "/v1/types/{}/agents/a/commands?wait=output&timeout_ms=",
            env.name(key)
        );
        path
    };
    for (key, body, timeout_ms, status) in [
        ("counter", ADD_2, 120_000, 200),
        ("sealed", ADD_2, 120_000, 200),
        ("clerk", r#"{"Ask":"may I?"}"#, 120_000, 200),
        ("idle", ADD_2, 1_000, 202),
    ] {
        let path = commands(key) + &timeout_ms.to_string();
        let request = env.request(Method::POST, &path, "sender");
        let request = request.header("content-type", "application/json");
        let (got, answered) = answer(request.body(body)).await;
        assert_eq!(got, status, "{key}: {answered}");
    }
}

#[tokio::test]
async fn an_address_that_is_not_loopback_is_refused() {
    let port = free_address().port();
    for host in ["0.0.0.0", "[::]", "192.0.2.1"] {
        let run = Command::new(env!("CARGO_BIN_EXE_truso-sdk-env"))
            .args(["--listen", &format!("{host}:{port}")])
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output();
        // At once: nothing is started first.
        let run = timeout(Duration::from_secs(30), run).await;
        let run = run.expect("did not exit in time").unwrap();
        assert!(!run.status.success(), "{host}");
        assert!(run.stdout.is_empty(), "{host}");
        let stderr = String::from_utf8(run.stderr).unwrap();
        assert!(stderr.contains("loopback"), "{host}: {stderr}");
    }
}

#[tokio::test]
async fn gateway_stops_and_starts_on_the_same_address() {
    let mut env = Env::start().await;
    let (status, body) = env.add("output").await;
    assert_eq!(status, 200, "{body}");

    let stopped = env.tell("stop-gateway").await;
    assert_eq!(stopped, json!({"event": "gateway-stopped"}));
    assert_eq!(env.readyz().await, None);

    let started = env.tell("start-gateway").await;
    assert_eq!(started, json!({"event": "ready"}));
    assert_eq!(env.readyz().await, Some(200));
    let outputs = env.outputs().await;
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    assert_eq!(outputs[0]["payload"], json!({"value": 2}));
}

#[tokio::test]
async fn node_stops_and_starts_while_the_gateway_serves() {
    let mut env = Env::start().await;
    let stopped = env.tell("stop-node").await;
    assert_eq!(stopped, json!({"event": "node-stopped"}));
    // Stored, and not processed.
    let (status, body) = env.add("").await;
    assert_eq!(status, 202, "{body}");
    assert!(env.outputs().await.is_empty());

    let started = env.tell("start-node").await;
    assert_eq!(started, json!({"event": "node-started"}));
    let processed = async {
        while env.outputs().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(T, processed).await.expect("not processed");

    let unknown = env.tell("dance").await;
    assert_eq!(
        unknown,
        json!({"event": "error", "message": "unknown command"})
    );
}

#[tokio::test]
async fn closing_stdin_ends_the_process() {
    let mut env = Env::start().await;
    let address = env.address;
    env.stdin = None;
    let (status, _) = env.end().await;
    assert!(status.success(), "{status}");
    TcpListener::bind(address).expect("the port is not free");
}

#[tokio::test]
async fn sigterm_ends_the_process() {
    let env = Env::start().await;
    let pid = env.child.id().unwrap().to_string();
    let killed = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(killed.unwrap().success());
    let (status, _) = env.end().await;
    assert!(status.success(), "{status}");
}

#[tokio::test]
async fn stderr_holds_no_token() {
    let mut env = Env::start().await;
    for token in ["all", "sender", "reader", "elsewhere"] {
        let path = format!("/v1/types/{}/agents/a/commands", env.name("counter"));
        let request = env.request(Method::POST, &path, token);
        let request = request.header("content-type", "application/json");
        answer(request.body(ADD_2)).await;
    }
    env.tell("stop-gateway").await;
    env.tell("start-gateway").await;
    let tokens: Vec<String> = ["all", "sender", "reader", "elsewhere"]
        .map(|name| env.token(name).to_owned())
        .to_vec();
    env.stdin = None;
    let (status, stderr) = env.end().await;
    assert!(status.success(), "{status}");
    // There is a log to hold one.
    assert!(stderr.contains("gateway listening"), "{stderr}");
    for token in tokens {
        // Any part of the secret.
        let secret = token.trim_start_matches("truso_");
        assert!(!stderr.contains(&secret[..16]), "a token is logged");
    }
}
