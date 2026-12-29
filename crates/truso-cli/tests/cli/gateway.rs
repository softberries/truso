//! `truso gateway` processes over a real node: a token made by the CLI, two
//! replicas on one storage, a replica started late, the node next to a
//! gateway, and readiness.

use reqwest::{Client, RequestBuilder, Response};
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use truso_storage::Owner;

use super::*;

/// The `Idempotency-Key` header.
const KEY_HEADER: &str = "idempotency-key";
/// How long a gateway that cannot follow is watched not to get ready: a
/// healthy one is ready well within it.
const HELD_NOT_READY: Duration = Duration::from_secs(5);

/// A token made by `truso gateway token`, with the roles `send` and `read`,
/// and the tokens file that holds its hash.
struct Token {
    token: String,
    dir: tempfile::TempDir,
}

impl Token {
    async fn new() -> Token {
        let (token, sha) = gateway_token().await;
        let dir = tempfile::tempdir().unwrap();
        let entry = format!(
            "[[token]]\nname = \"app\"\nsha256 = \"{sha}\"\n\
             roles = [\"send\", \"read\"]\ntypes = [\"*\"]\n"
        );
        std::fs::write(dir.path().join("tokens.toml"), entry).unwrap();
        Token { token, dir }
    }
}

/// A `truso gateway` process serving one agent type, killed when dropped.
struct Gateway {
    child: Child,
    addr: String,
    name: String,
    token: String,
    client: Client,
}

impl Gateway {
    /// Starts one and waits until it listens.
    async fn start(f: &StorageFixture, name: &str, token: &Token) -> Gateway {
        // The CLI cannot report a port it chose: take one that is free now.
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_truso"));
        cmd.args(["gateway", "--listen", &addr, "--types", name, "--tokens"])
            .arg(token.dir.path().join("tokens.toml"));
        for var in STORAGE_VARS {
            cmd.env_remove(var);
        }
        cmd.envs(f.node_env()).kill_on_drop(true);
        let mut gateway = Gateway {
            child: cmd.spawn().expect("spawn truso"),
            addr,
            name: name.to_owned(),
            token: token.token.clone(),
            client: Client::builder().no_proxy().build().unwrap(),
        };
        let deadline = Instant::now() + T;
        while http_get(&gateway.addr, "/healthz").await.is_none() {
            assert!(
                gateway.child.try_wait().unwrap().is_none(),
                "the gateway exited before answering"
            );
            assert!(Instant::now() < deadline, "no /healthz");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        gateway
    }

    /// Starts one and waits until it follows every partition.
    async fn ready(f: &StorageFixture, name: &str, token: &Token) -> Gateway {
        let gateway = Gateway::start(f, name, token).await;
        gateway.wait_ready().await;
        gateway
    }

    async fn wait_ready(&self) {
        let deadline = Instant::now() + T;
        loop {
            let (status, body) = http_get(&self.addr, "/readyz").await.expect("readyz");
            if status == 200 {
                return;
            }
            assert_eq!(status, 503);
            assert!(body.contains(r#""code":"not_ready""#), "readyz body");
            assert!(Instant::now() < deadline, "not ready");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Kills the process and waits until it is gone.
    async fn kill(mut self) {
        self.child.kill().await.expect("kill the gateway");
    }

    /// The URL of `path` below the served type.
    fn url(&self, path: &str) -> String {
        format!("http://{}/v1/types/{}/{path}", self.addr, self.name)
    }

    /// A `GET` of `path` with the token, without a time limit of its own.
    fn get(&self, path: &str) -> RequestBuilder {
        self.client.get(self.url(path)).bearer_auth(&self.token)
    }

    /// A command [`ADD_2`] for `agent`, with `query` and without a token.
    fn add(&self, agent: &str, query: &str) -> RequestBuilder {
        let url = self.url(&format!("agents/{agent}/commands?{query}"));
        let request = self.client.post(url);
        request
            .header("content-type", "application/json")
            .body(ADD_2)
    }

    /// The status and JSON body of the answer to [`Gateway::add`] with the
    /// token and, if given, an `Idempotency-Key`.
    async fn send(&self, agent: &str, query: &str, key: Option<&str>) -> (u16, Value) {
        let mut request = self.add(agent, query).bearer_auth(&self.token);
        if let Some(key) = key {
            request = request.header(KEY_HEADER, key);
        }
        answer(request).await
    }

    /// A page of `path`.
    async fn page(&self, path: &str) -> Value {
        let (status, page) = answer(self.get(path)).await;
        assert_eq!(status, 200);
        page
    }

    /// The stream of `agent`'s outputs. Every output committed after this
    /// returns is delivered: the gateway answers once it is subscribed.
    async fn follow(&self, agent: &str) -> Events {
        let request = self.get(&format!("agents/{agent}/outputs"));
        let request = request.header("accept", "text/event-stream");
        let response = timeout(T, request.send()).await.expect("no answer");
        let response = response.expect("the stream");
        assert_eq!(response.status().as_u16(), 200);
        Events {
            response,
            read: Vec::new(),
        }
    }
}

/// The status and JSON body of the answer to `request`.
async fn answer(request: RequestBuilder) -> (u16, Value) {
    let answered = async {
        let response = request.send().await.expect("an answer");
        let status = response.status().as_u16();
        let body = response.bytes().await.expect("a body");
        (status, serde_json::from_slice(&body).expect("a JSON body"))
    };
    timeout(T, answered).await.expect("no answer")
}

/// The server-sent events of a response.
struct Events {
    response: Response,
    read: Vec<u8>,
}

impl Events {
    /// The next `output` event: its id and its data. Heartbeats are skipped.
    async fn output(&mut self) -> (u64, Value) {
        let found = async {
            loop {
                while let Some(end) = self.read.windows(2).position(|w| w == b"\n\n") {
                    let event: Vec<u8> = self.read.drain(..end + 2).collect();
                    let event = String::from_utf8(event).expect("UTF-8");
                    let field = |name: &str| event.lines().find_map(|l| l.strip_prefix(name));
                    let Some(kind) = field("event: ") else {
                        continue;
                    };
                    assert_eq!(kind, "output");
                    let id = field("id: ").expect("an id").parse().expect("a number");
                    let data = field("data: ").expect("data");
                    return (id, serde_json::from_str(data).expect("JSON data"));
                }
                let chunk = self.response.chunk().await.expect("the stream failed");
                self.read
                    .extend_from_slice(&chunk.expect("the stream ended"));
            }
        };
        timeout(T, found).await.expect("no output event")
    }
}

/// The sequence number and value of each output of a page or of answers.
fn values<'a>(outputs: impl IntoIterator<Item = &'a Value>) -> Vec<(u64, i64)> {
    let pair = |out: &Value| {
        let seq = out["seq"].as_u64().expect("seq");
        (seq, out["payload"]["value"].as_i64().expect("value"))
    };
    outputs.into_iter().map(pair).collect()
}

fn items(page: &Value) -> &Vec<Value> {
    page["items"].as_array().expect("items")
}

#[tokio::test]
async fn a_token_made_by_the_cli_is_accepted() {
    let (f, name, node) = counter_node("cli-gw-token").await;
    let token = Token::new().await;
    let gateway = Gateway::ready(f, &name, &token).await;

    let (status, body) = answer(gateway.add("acct-1", "wait=processed")).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (401, &json!("unauthorized"))
    );
    // A token the file does not hold.
    let (other, _) = gateway_token().await;
    let refused = gateway.add("acct-1", "wait=processed").bearer_auth(other);
    assert_eq!(answer(refused).await.0, 401);

    let (status, body) = gateway.send("acct-1", "wait=output", None).await;
    assert_eq!((status, &body["status"]), (200, &json!("accepted")));
    assert_eq!(body["output"]["payload"], json!({"value": 2}));
    // Nothing of the refused requests was stored.
    let page = gateway.page("agents/acct-1/outputs").await;
    assert_eq!(items(&page).len(), 1);
    node.stop().await;
}

#[tokio::test]
async fn send_through_one_replica_and_wait_through_another() {
    let (f, name, node) = counter_node("cli-gw-two").await;
    let token = Token::new().await;
    let a = Gateway::ready(f, &name, &token).await;
    let b = Gateway::ready(f, &name, &token).await;
    let mut events = b.follow("acct-1").await;

    let key = Some("order-1");
    let (status, stored) = a.send("acct-1", "wait=stored", key).await;
    assert_eq!((status, &stored["status"]), (202, &json!("stored")));
    let (status, again) = b.send("acct-1", "wait=processed", key).await;
    assert_eq!((status, &again["status"]), (200, &json!("duplicate")));
    // Another command, stored after the first one.
    assert_eq!(again["partition"], stored["partition"]);
    assert!(again["offset"].as_i64() > stored["offset"].as_i64());

    let (id, first) = events.output().await;
    assert_eq!(first["agent_id"], "acct-1");
    assert_eq!(first["payload"], json!({"value": 2}));
    assert_eq!(first["seq"], id);
    // The next one on the stream is the next command's: the duplicate put
    // out nothing.
    let (status, _) = a.send("acct-1", "wait=stored", Some("order-2")).await;
    assert_eq!(status, 202);
    let (next, second) = events.output().await;
    assert_eq!(second["payload"], json!({"value": 4}));
    assert!(next > id);
    let page = b.page("agents/acct-1/outputs").await;
    assert_eq!(values(items(&page)), [(id, 2), (next, 4)]);
    node.stop().await;
}

#[tokio::test]
async fn replica_started_later_serves_listings_of_earlier_outputs() {
    let (f, name, node) = counter_node("cli-gw-late").await;
    let token = Token::new().await;
    let a = Gateway::ready(f, &name, &token).await;
    let mut answered = Vec::new();
    for _ in 0..3 {
        let (status, mut body) = a.send("acct-1", "wait=output", None).await;
        assert_eq!((status, &body["status"]), (200, &json!("accepted")));
        answered.push(body["output"].take());
    }
    let answered = values(&answered);
    assert_eq!(answered.iter().map(|o| o.1).collect::<Vec<_>>(), [2, 4, 6]);
    // Neither the gateway that took the commands nor the node is left.
    a.kill().await;
    node.stop().await;

    let b = Gateway::ready(f, &name, &token).await;
    let first = b.page("agents/acct-1/outputs?limit=2").await;
    assert_eq!(first["more"], true);
    let next = first["next"].as_str().expect("a cursor");
    let rest = b
        .page(&format!("agents/acct-1/outputs?cursor={next}"))
        .await;
    assert_eq!(rest["more"], false);
    let listed = items(&first).iter().chain(items(&rest));
    assert_eq!(values(listed), answered);
}

/// The owners of the type's partitions, once the node has published all.
async fn owners(f: &StorageFixture, name: &str) -> Vec<(i32, Owner)> {
    let owners = f.storage().owners();
    let deadline = Instant::now() + T;
    loop {
        let map = owners.load().await.expect("the owners");
        let mut of_type: Vec<_> = map
            .into_iter()
            .filter(|((n, _), _)| n == name)
            .map(|((_, partition), owner)| (partition, owner))
            .collect();
        if of_type.len() == PARTITIONS as usize {
            of_type.sort_by_key(|(partition, _)| *partition);
            return of_type;
        }
        assert!(Instant::now() < deadline, "not every partition is owned");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// An agent id in each partition.
fn an_agent_per_partition() -> Vec<String> {
    let agent_in = |p| {
        let mut ids = (0..).map(|n| format!("acct-{n}"));
        ids.find(|id| partition_for(id, PARTITIONS) == p).unwrap()
    };
    (0..PARTITIONS).map(agent_in).collect()
}

/// A gateway that opened a writer or joined the consumer group would take
/// partitions from the node, which would publish itself anew (a later
/// `since_ms`) once it had them back, or not process at all.
#[tokio::test]
async fn gateway_does_not_disturb_the_node() {
    let (f, name, node) = counter_node("cli-gw-node").await;
    let before = owners(f, &name).await;
    let printed = truso(f, &["owners", &name]).await;
    assert!(printed.status.success(), "stderr: {}", stderr(&printed));
    let token = Token::new().await;
    let gateway = Gateway::ready(f, &name, &token).await;

    let agents = an_agent_per_partition();
    for _ in 0..2 {
        for agent in &agents {
            let out = truso(f, &["send", &name, agent, ADD_2]).await;
            assert!(out.status.success(), "send failed: {}", stderr(&out));
        }
    }
    let reader = f.storage().reader();
    for agent in &agents {
        // Through the gateway, which reads while the node writes.
        let deadline = Instant::now() + T;
        let page = loop {
            let page = gateway.page(&format!("agents/{agent}/outputs")).await;
            if items(&page).len() >= 2 {
                break page;
            }
            assert!(Instant::now() < deadline, "a command was not processed");
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let outputs: Vec<_> = values(items(&page)).iter().map(|o| o.1).collect();
        assert_eq!(outputs, [2, 4]);
        let partition = partition_for(agent, PARTITIONS);
        let journal = reader.read_partition(&name, partition, 0);
        let journal = timeout(T, journal).await.unwrap().unwrap();
        let taken = journal
            .iter()
            .filter(|(_, env)| env.agent_id == *agent && env.kind() == Kind::InputReceived);
        assert_eq!(taken.count(), 2, "each command is taken once");
    }

    assert_eq!(owners(f, &name).await, before);
    let after = truso(f, &["owners", &name]).await;
    assert!(after.status.success(), "stderr: {}", stderr(&after));
    assert_eq!(stdout(&after), stdout(&printed));
    assert_eq!(stdout(&after).matches("  cli-node  ").count(), agents.len());
    node.stop().await;
}

/// Takes away a part of the type's layout that only the followers need:
/// the gateway starts and listens, but cannot follow until
/// `Storage::ensure` has put it back.
fn break_following(f: &StorageFixture, name: &str) {
    if let Some(kafka) = f.kafka() {
        kafka.delete_topic(&format!("truso.{name}.outputs"));
    } else {
        let postgres = f.postgres().expect("a backend");
        let sql = "DELETE FROM truso.partitions WHERE agent_type = :'name';";
        postgres.psql(sql, &[("name", name)]);
    }
}

#[tokio::test]
async fn readyz_is_503_until_followers_are_open_then_200() {
    let f = fixture().await;
    let name = f.unique_name("cli-gw-ready");
    f.storage().ensure(&name, PARTITIONS).await.unwrap();
    break_following(f, &name);
    let token = Token::new().await;
    let gateway = Gateway::start(f, &name, &token).await;

    // It listens before it is ready, so a healthy gateway answers 503 for a
    // moment too: only one that still does well past a startup is held back.
    let held = Instant::now() + HELD_NOT_READY;
    while Instant::now() < held {
        let (status, body) = http_get(&gateway.addr, "/readyz").await.expect("readyz");
        assert_eq!(status, 503);
        assert!(body.contains(r#""code":"not_ready""#), "readyz body");
        let (status, body) = answer(gateway.get("agents/a/outputs")).await;
        assert_eq!((status, &body["error"]["code"]), (503, &json!("not_ready")));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Kafka refuses to create a topic it is still deleting.
    let storage = f.storage();
    let deadline = Instant::now() + T;
    while storage.ensure(&name, PARTITIONS).await.is_err() {
        assert!(Instant::now() < deadline, "the layout was not put back");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    gateway.wait_ready().await;
    let page = gateway.page("agents/a/outputs").await;
    assert!(items(&page).is_empty());
}

#[tokio::test]
async fn openapi_is_printed_without_a_backend() {
    let kafka = [("TRUSO_KAFKA_BOOTSTRAP", "127.0.0.1:1")];
    let postgres = [
        ("TRUSO_STORAGE", "postgres"),
        ("TRUSO_POSTGRES_URL", "postgres://truso@127.0.0.1:1/truso"),
    ];
    for env in [&kafka[..], &postgres[..]] {
        let out = run(env, &["gateway", "openapi"]).await;
        assert!(out.status.success(), "stderr: {}", stderr(&out));
        let document: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(document["openapi"], "3.1.0");
    }
}

/// The copy that client SDKs are generated from. Set `TRUSO_UPDATE_OPENAPI=1`
/// to write it anew.
#[tokio::test]
async fn committed_openapi_document_is_current() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../sdks/openapi.json");
    let out = run(&[], &["gateway", "openapi"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    if std::env::var("TRUSO_UPDATE_OPENAPI").is_ok_and(|v| v == "1") {
        std::fs::write(path, &out.stdout).unwrap();
    }
    let committed = std::fs::read(path).unwrap_or_default();
    assert!(
        out.stdout == committed,
        "sdks/openapi.json is not what `truso gateway openapi` prints: run this test with \
         TRUSO_UPDATE_OPENAPI=1"
    );
}
