//! Per-agent encryption of the journal and its blobs, result commands and
//! dead letters, and erase (M2c), on the storage of `TRUSO_TEST_STORAGE`:
//! what an encrypted type stores holds no plaintext, an unencrypted type is
//! unchanged, encrypted partitions replay on a fresh node, with or without
//! the flag, after an erase no reader yields the agent's plaintext and
//! the agent never runs again, a lost key quarantines its agent only,
//! until the key is restored or the agent erased, records written before
//! the type was encrypted stay plaintext after an erase (a documented
//! limit), and a 5 MiB event round-trips through a sealed blob.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use truso_blob::{BlobError, BlobRef, BlobStore, ObjectBlobStore};
use truso_core::{Agent, Ctx, Decision, Envelope, Input, Kind, LlmRequest, ToolOutcome};
use truso_crypt::AgentKey;
use truso_effects::{FakeLlm, HttpTool, Semantics};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_state::{RedbStore, StateStore};
use truso_storage::{DeadReason, DeadRecord, Storage, headers, partition_for};
use truso_testkit::{
    Backend, CommandClient, JournalChecker, StorageFixture, ToolServer, Violation, change_keys,
    skip_unless,
};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of the agent type in these tests.
const PARTITIONS: i32 = 2;
/// Upper bound on any wait for the node or the backend.
const T: Duration = Duration::from_secs(60);
/// Text every test command carries: it must not reach the journal of an
/// encrypted type.
const MARKER: &str = "MARKER-7f3a";

/// An agent that keeps the text of each `Put` and emits all of it on
/// `Report`; `Fill` puts a text of `bytes` bytes made of [`MARKER`], and
/// `Digest` emits a [`Digest`] of the texts.
struct Vault;

#[derive(Serialize, Deserialize)]
enum Cmd {
    Put { text: String },
    Report,
    Fill { bytes: usize },
    Digest,
}

/// The size and FNV-1a hash of what a [`Vault`] holds.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
struct Digest {
    bytes: usize,
    hash: u64,
}

impl Digest {
    /// The digest of `texts`, each followed by a zero byte.
    fn of(texts: &[String]) -> Digest {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut bytes = 0;
        for text in texts {
            for &b in text.as_bytes().iter().chain(&[0]) {
                hash = (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            }
            bytes += text.len();
        }
        Digest { bytes, hash }
    }
}

/// A text of `bytes` bytes (rounded up to whole markers) made of [`MARKER`].
fn marker_text(bytes: usize) -> String {
    MARKER.repeat(bytes.div_ceil(MARKER.len()))
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct State {
    texts: Vec<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
enum Event {
    Put { text: String },
}

/// What a [`Vault`] holds.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Report {
    texts: Vec<String>,
}

impl Agent for Vault {
    const TYPE: &'static str = "vault";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Cmd::Put { text }) => Decision::Accept(vec![Event::Put { text }]),
            Input::Command(Cmd::Report) => {
                ctx.emit(&Report {
                    texts: state.texts.clone(),
                });
                Decision::Accept(vec![])
            }
            Input::Command(Cmd::Fill { bytes }) => Decision::Accept(vec![Event::Put {
                text: marker_text(bytes),
            }]),
            Input::Command(Cmd::Digest) => {
                ctx.emit(&Digest::of(&state.texts));
                Decision::Accept(vec![])
            }
            _ => Decision::Reject("commands only".into()),
        }
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Put { text } => state.texts.push(text.clone()),
        }
    }
}

/// A memory blob store that records the bytes and media type of every put.
struct Recording {
    inner: ObjectBlobStore,
    puts: Mutex<Vec<(Vec<u8>, String)>>,
}

impl Recording {
    fn new() -> Recording {
        Recording {
            inner: ObjectBlobStore::memory(),
            puts: Mutex::default(),
        }
    }
}

type BlobFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BlobError>> + Send + 'a>>;

impl BlobStore for Recording {
    fn put<'a>(&'a self, bytes: &'a [u8], media_type: &'a str) -> BlobFuture<'a, BlobRef> {
        self.puts
            .lock()
            .unwrap()
            .push((bytes.to_vec(), media_type.to_owned()));
        self.inner.put(bytes, media_type)
    }

    fn get<'a>(&'a self, blob: &'a BlobRef) -> BlobFuture<'a, Vec<u8>> {
        self.inner.get(blob)
    }
}

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// Sets up a new agent type and returns a storage instance for clients and
/// readers, its name and a client.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

/// Starts a node running [`Vault`] as agent type `name`, encrypted if
/// `encrypted`, with its state stores in `state_dir` and `blobs` as its
/// blob store, if any.
async fn start(
    name: &str,
    encrypted: bool,
    state_dir: &Path,
    blobs: Option<Arc<dyn BlobStore>>,
) -> Running {
    let opts = AgentOptions::new(PARTITIONS)
        .name(name)
        .encrypted(encrypted);
    let mut builder = Node::builder()
        .storage(fixture().await.storage())
        .state_dir(state_dir)
        .register::<Vault>(opts);
    if let Some(blobs) = blobs {
        builder = builder.blob_store(blobs);
    }
    let node = builder.build().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

async fn stop(node: Running) {
    node.stop.send(()).unwrap();
    timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

fn put(text: impl Into<String>) -> Cmd {
    Cmd::Put { text: text.into() }
}

/// The reports emitted so far, waiting for `expected` in all, as
/// `(agent id, report)` in seq order per agent.
async fn reports(client: &CommandClient, expected: usize) -> Vec<(String, u64, Report)> {
    let mut outs = client.outputs::<Report>(expected, T).await;
    assert_eq!(outs.len(), expected, "outputs: {outs:?}");
    outs.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    outs
}

/// The last report of `agent` among `reports`.
fn last_of(reports: &[(String, u64, Report)], agent: &str) -> Report {
    reports
        .iter()
        .filter(|(a, _, _)| a == agent)
        .max_by_key(|(_, seq, _)| *seq)
        .map(|(_, _, r)| r.clone())
        .unwrap_or_else(|| panic!("no report of {agent}"))
}

/// Every journal record of agent type `name`, of every partition.
async fn journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        let records = timeout(T, storage.reader().read_partition(name, p, 0))
            .await
            .expect("journal read did not reach the end")
            .unwrap();
        all.extend(records.into_iter().map(|(_, env)| env));
    }
    all
}

fn holds_marker(bytes: &[u8]) -> bool {
    bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
}

/// The agents that have a key, over all partitions of `name`.
async fn agents_with_keys(storage: &Arc<dyn Storage>, name: &str) -> BTreeSet<String> {
    let mut agents = BTreeSet::new();
    for p in 0..PARTITIONS {
        let keys = storage.keys().load(name, p).await.unwrap();
        agents.extend(keys.into_keys());
    }
    agents
}

/// What the journal checker finds in the history of `name`, with the
/// payloads in `blobs` fetched first if given.
async fn violations(
    storage: &Arc<dyn Storage>,
    name: &str,
    blobs: Option<&dyn BlobStore>,
) -> Vec<Violation> {
    let storage = storage.as_ref();
    let report = match blobs {
        Some(blobs) => {
            let check = JournalChecker::check_with_blobs(storage, name, PARTITIONS, blobs);
            timeout(T, check).await
        }
        None => timeout(T, JournalChecker::check(storage, name, PARTITIONS)).await,
    };
    report.expect("the check did not end").unwrap().violations
}

/// Asserts that the journal checker finds the history of `name` clean.
async fn assert_checked(storage: &Arc<dyn Storage>, name: &str, blobs: Option<&dyn BlobStore>) {
    let found = violations(storage, name, blobs).await;
    assert!(found.is_empty(), "journal invariant violations: {found:#?}");
}

/// Asserts that the journal checker finds in the history of `name`
/// exactly one [`Violation::Undecryptable`] for each sealed record of
/// `agent`, whose key is absent, and nothing else.
async fn assert_checked_without_key_of(storage: &Arc<dyn Storage>, name: &str, agent: &str) {
    let records = journal(storage, name).await;
    let expected: Vec<Violation> = records_of(&records, agent)
        .into_iter()
        .filter(|env| env.encryption.is_some())
        .map(|env| Violation::Undecryptable {
            agent_id: agent.to_owned(),
            seq: env.seq,
        })
        .collect();
    assert!(!expected.is_empty(), "no sealed record of {agent}");
    let mut found = violations(storage, name, None).await;
    found.sort_by_key(|v| match v {
        Violation::Undecryptable { seq, .. } => *seq,
        _ => 0,
    });
    assert_eq!(found, expected);
}

/// 200 KB of text holding [`MARKER`]: over the blob threshold.
fn large_text() -> String {
    let mut text = MARKER.repeat(200_000 / MARKER.len());
    text.push_str(MARKER);
    text
}

#[tokio::test]
async fn journal_and_blobs_of_an_encrypted_type_hold_no_plaintext() {
    let (storage, name, client) = setup("enc-no-plain").await;
    let dir = tempfile::tempdir().unwrap();
    let blobs = Arc::new(Recording::new());
    let node = start(&name, true, dir.path(), Some(blobs.clone())).await;
    client.send_json("a", &put(MARKER)).await;
    client.send_json("a", &put(large_text())).await;
    client.send_json("b", &put(format!("b {MARKER}"))).await;
    client.send_raw("b", MARKER.as_bytes()).await;
    client.send_json("a", &Cmd::Report).await;
    let outs = reports(&client, 1).await;
    assert_eq!(last_of(&outs, "a").texts, [MARKER.to_owned(), large_text()]);
    stop(node).await;

    let records = journal(&storage, &name).await;
    assert!(records.len() >= 8, "{} records", records.len());
    for env in &records {
        assert!(!holds_marker(&env.payload), "plaintext payload: {env:?}");
        if let Some(reason) = &env.reason {
            assert!(!reason.contains(MARKER), "plaintext reason: {env:?}");
        }
        // A sealed reason is marked too, with an empty payload.
        if !env.payload.is_empty() || env.blob.is_some() || env.reason.is_some() {
            assert!(env.encryption.is_some(), "unencrypted record: {env:?}");
        }
    }
    // The undecodable command was journaled as rejected, with a reason.
    assert!(records.iter().any(|e| e.reason.is_some()));
    {
        let puts = blobs.puts.lock().unwrap();
        assert!(!puts.is_empty(), "the large event was not offloaded");
        for (bytes, media_type) in puts.iter() {
            assert!(!holds_marker(bytes), "plaintext blob");
            assert_eq!(media_type, "application/octet-stream");
        }
    }
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}

#[tokio::test]
async fn unencrypted_type_is_unaffected() {
    let (storage, name, client) = setup("enc-off").await;
    let dir = tempfile::tempdir().unwrap();
    let blobs = Arc::new(Recording::new());
    let node = start(&name, false, dir.path(), Some(blobs.clone())).await;
    client.send_json("a", &put(MARKER)).await;
    client.send_json("a", &put(large_text())).await;
    client.send_json("a", &Cmd::Report).await;
    reports(&client, 1).await;
    stop(node).await;

    let records = journal(&storage, &name).await;
    assert!(records.iter().all(|env| env.encryption.is_none()));
    assert!(records.iter().any(|env| holds_marker(&env.payload)));
    assert!(agents_with_keys(&storage, &name).await.is_empty());
    {
        let puts = blobs.puts.lock().unwrap();
        assert!(!puts.is_empty());
        for (bytes, media_type) in puts.iter() {
            assert!(holds_marker(bytes));
            assert_eq!(media_type, "application/json");
        }
    }
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}

#[tokio::test]
async fn fresh_node_replays_an_encrypted_partition() {
    let (storage, name, client) = setup("enc-replay").await;
    let first_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, first_dir.path(), None).await;
    for agent in ["a", "b", "c"] {
        for n in 0..3 {
            client
                .send_json(agent, &put(format!("{agent}{n} {MARKER}")))
                .await;
        }
    }
    client.send_json("a", &Cmd::Report).await;
    client.send_json("c", &Cmd::Report).await;
    let first = reports(&client, 2).await;
    stop(node).await;

    // Another node, with an empty state dir: everything is replayed.
    let second_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, second_dir.path(), None).await;
    client.send_json("a", &Cmd::Report).await;
    client.send_json("c", &Cmd::Report).await;
    let all = reports(&client, 4).await;
    stop(node).await;
    for agent in ["a", "c"] {
        let before = last_of(&first, agent);
        assert_eq!(before.texts.len(), 3);
        assert_eq!(last_of(&all, agent), before, "{agent}");
    }
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn key_exists_once_per_agent_after_many_commands() {
    let (storage, name, client) = setup("enc-keys").await;
    let dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, dir.path(), None).await;
    let agents: Vec<String> = (0..6).map(|i| format!("agent-{i}")).collect();
    for n in 0..5 {
        for agent in &agents {
            client.send_json(agent, &put(format!("{n}"))).await;
        }
    }
    for agent in &agents {
        client.send_json(agent, &Cmd::Report).await;
    }
    let outs = reports(&client, agents.len()).await;
    for agent in &agents {
        assert_eq!(last_of(&outs, agent).texts.len(), 5);
    }
    stop(node).await;

    let records = journal(&storage, &name).await;
    for p in 0..PARTITIONS {
        let keys = storage.keys().load(&name, p).await.unwrap();
        let expected: HashSet<&str> = agents
            .iter()
            .filter(|a| partition_for(a, PARTITIONS) == p)
            .map(String::as_str)
            .collect();
        let held: HashSet<&str> = keys.keys().map(String::as_str).collect();
        assert_eq!(held, expected, "partition {p}");
        // Each agent's records all name its one key.
        for (agent, key) in &keys {
            let ids: HashSet<&str> = records
                .iter()
                .filter(|env| &env.agent_id == agent)
                .filter_map(|env| env.encryption.as_ref())
                .map(|enc| enc.key_id.as_str())
                .collect();
            assert_eq!(ids, HashSet::from([key.id()]), "{agent}");
        }
    }
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn node_without_the_flag_replays_and_runs_encrypted_agents() {
    let (storage, name, client) = setup("enc-flag-off").await;
    let first_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, first_dir.path(), None).await;
    client.send_json("a", &put(format!("one {MARKER}"))).await;
    client.send_json("a", &put(format!("two {MARKER}"))).await;
    client.send_json("a", &Cmd::Report).await;
    let first = reports(&client, 1).await;
    stop(node).await;

    // A node registering the type without the flag takes over.
    let second_dir = tempfile::tempdir().unwrap();
    let node = start(&name, false, second_dir.path(), None).await;
    client.send_json("a", &put(format!("three {MARKER}"))).await;
    client.send_json("a", &Cmd::Report).await;
    client.send_json("c", &put(format!("new {MARKER}"))).await;
    client.send_json("c", &Cmd::Report).await;
    let all = reports(&client, 3).await;
    stop(node).await;

    let mut expected = last_of(&first, "a").texts;
    assert_eq!(expected.len(), 2);
    expected.push(format!("three {MARKER}"));
    assert_eq!(last_of(&all, "a").texts, expected);
    assert_eq!(last_of(&all, "c").texts, [format!("new {MARKER}")]);

    let records = journal(&storage, &name).await;
    let of = |agent: &str| -> Vec<&Envelope> {
        let mut r: Vec<&Envelope> = records.iter().filter(|e| e.agent_id == agent).collect();
        r.sort_by_key(|e| e.seq);
        r
    };
    // Agent a: its first records encrypted, those after the switch plaintext.
    let sealed: Vec<bool> = of("a")
        .iter()
        .filter(|e| !e.payload.is_empty())
        .map(|e| e.encryption.is_some())
        .collect();
    assert!(
        sealed.first() == Some(&true) && sealed.last() == Some(&false),
        "{sealed:?}"
    );
    assert!(
        sealed.windows(2).all(|w| w[0] || !w[1]),
        "an encrypted record after a plaintext one: {sealed:?}"
    );
    assert!(of("a").iter().any(|e| holds_marker(&e.payload)));
    // The new agent: plaintext, and no key.
    let c = of("c");
    assert!(!c.is_empty());
    assert!(c.iter().all(|e| e.encryption.is_none()));
    assert!(c.iter().any(|e| holds_marker(&e.payload)));
    let with_keys = agents_with_keys(&storage, &name).await;
    assert_eq!(with_keys, BTreeSet::from(["a".to_owned()]));
    assert_checked(&storage, &name, None).await;
}

/// An agent that asks the LLM and calls tools with the text of its
/// commands, and keeps what comes back; folding a `Boom` panics.
struct Researcher;

#[derive(Serialize, Deserialize)]
enum Query {
    Ask { text: String },
    Lookup { tool: String, text: String },
    Boom { text: String },
    Report,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
enum Found {
    Text(String),
    Boom(String),
}

impl Agent for Researcher {
    const TYPE: &'static str = "researcher";
    type State = State;
    type Command = Query;
    type Event = Found;

    fn handle(state: &State, input: Input<Query>, ctx: &mut Ctx) -> Decision<Found> {
        let found = match input {
            Input::Command(Query::Ask { text }) => {
                ctx.call_llm(LlmRequest::prompt("fake", text, 64));
                return Decision::Accept(vec![]);
            }
            Input::Command(Query::Lookup { tool, text }) => {
                ctx.call_tool(&tool, &json!({ "q": text }));
                return Decision::Accept(vec![]);
            }
            Input::Command(Query::Boom { text }) => Found::Boom(text),
            Input::Command(Query::Report) => {
                ctx.emit(&Report {
                    texts: state.texts.clone(),
                });
                return Decision::Accept(vec![]);
            }
            Input::LlmResult(result) => Found::Text(result.text()),
            Input::ToolResult(result) => match result.outcome {
                ToolOutcome::Ok(value) => Found::Text(value.to_string()),
                ToolOutcome::Failed(reason)
                | ToolOutcome::Rejected(reason)
                | ToolOutcome::Unknown(reason) => Found::Text(reason),
            },
            _ => return Decision::Reject("late".into()),
        };
        Decision::Accept(vec![found])
    }

    fn apply(state: &mut State, event: &Found) {
        match event {
            Found::Text(text) => state.texts.push(text.clone()),
            Found::Boom(_) => panic!("boom"),
        }
    }
}

/// Name of the tool [`Researcher`] calls.
const LOOKUP: &str = "lookup";

/// Waits until `agent` reports `n` texts, sending a `Report` each try;
/// returns them.
async fn texts_of(client: &CommandClient, agent: &str, n: usize) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + T;
    let mut sent = 0;
    loop {
        client.send_json(agent, &Query::Report).await;
        sent += 1;
        let outs = client
            .outputs::<Report>(sent, Duration::from_secs(10))
            .await;
        if let Some(texts) = outs
            .iter()
            .filter(|(a, _, _)| a == agent)
            .map(|(_, _, r)| r.texts.clone())
            .find(|texts| texts.len() >= n)
        {
            return texts;
        }
        assert!(tokio::time::Instant::now() < deadline, "reports: {outs:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Whether any of `headers` holds [`MARKER`] in its name or value.
fn header_holds_marker(headers: &[(String, Vec<u8>)]) -> bool {
    headers
        .iter()
        .any(|(k, v)| k.contains(MARKER) || holds_marker(v))
}

#[tokio::test]
async fn result_commands_and_dead_letters_hold_no_plaintext() {
    let (storage, name, client) = setup("enc-results").await;
    let dir = tempfile::tempdir().unwrap();
    let server = ToolServer::start().await;
    let tool = HttpTool::new(LOOKUP, server.url(LOOKUP), Semantics::Idempotent, json!({})).unwrap();
    let node = Node::builder()
        .storage(fixture().await.storage())
        .state_dir(dir.path())
        .llm(Arc::new(FakeLlm::new()))
        .tool(Arc::new(tool))
        .register::<Researcher>(
            AgentOptions::new(PARTITIONS)
                .name(&name)
                .tools([LOOKUP])
                .encrypted(true),
        )
        .build()
        .unwrap();
    let (stop_tx, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    let node = Running {
        stop: stop_tx,
        handle,
    };

    // An LLM result, a tool result and a rejection whose reason names the
    // tool, each holding the marker.
    let unknown_tool = format!("lookup-{MARKER}");
    client
        .send_json(
            "a",
            &Query::Ask {
                text: format!("ask {MARKER}"),
            },
        )
        .await;
    client
        .send_json(
            "a",
            &Query::Lookup {
                tool: LOOKUP.into(),
                text: format!("find {MARKER}"),
            },
        )
        .await;
    client
        .send_json(
            "a",
            &Query::Lookup {
                tool: unknown_tool.clone(),
                text: "x".into(),
            },
        )
        .await;
    // Dead letters: a panicking fold of `a`, and of a new agent `b` of the
    // same partition, and a misplaced command of `a` with a reason.
    let p = partition_for("a", PARTITIONS);
    let b = (0..)
        .map(|i| format!("b{i}"))
        .find(|id| partition_for(id, PARTITIONS) == p)
        .unwrap();
    let boom = Query::Boom {
        text: format!("boom {MARKER}"),
    };
    client.send_json("a", &boom).await;
    client.send_json(&b, &boom).await;
    let misplaced = serde_json::to_vec(&Query::Boom {
        text: format!("misplaced {MARKER}"),
    })
    .unwrap();
    let why = format!("why {MARKER}");
    storage
        .command_sink(&name)
        .unwrap()
        .send_to_partition(1 - p, "a", &misplaced, &[(headers::REASON, &why)])
        .await
        .unwrap();

    // The agent used every result.
    let texts = texts_of(&client, "a", 3).await;
    assert_eq!(texts.len(), 3, "{texts:?}");
    assert!(texts.iter().all(|t| t.contains(MARKER)), "{texts:?}");
    assert!(texts.contains(&format!("echo: ask {MARKER}")), "{texts:?}");
    assert!(texts.iter().any(|t| t.contains(&unknown_tool)), "{texts:?}");

    let dead = timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(&name).await.unwrap();
            if dead.len() >= 3 {
                return dead;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("three dead letters");
    stop(node).await;

    let mut reasons: Vec<DeadReason> = dead.iter().map(|d| d.reason).collect();
    reasons.sort_by_key(|r| r.as_str());
    assert_eq!(
        reasons,
        [
            DeadReason::AgentPanic,
            DeadReason::AgentPanic,
            DeadReason::Misplaced
        ]
    );
    for rec in &dead {
        assert!(
            !holds_marker(&rec.payload),
            "plaintext dead letter: {rec:?}"
        );
        assert!(
            !header_holds_marker(&rec.headers),
            "plaintext header: {rec:?}"
        );
        if rec.reason == DeadReason::AgentPanic {
            assert!(!rec.payload.is_empty(), "{rec:?}");
            let enc = rec.headers.iter().any(|(k, _)| k == headers::DEAD_ENC);
            assert!(enc, "no truso-dead-enc: {rec:?}");
        }
    }
    assert!(agents_with_keys(&storage, &name).await.contains(&b));

    let mut results = Vec::new();
    for p in 0..PARTITIONS {
        let commands = timeout(T, storage.reader().read_commands(&name, p))
            .await
            .unwrap()
            .unwrap();
        results.extend(
            commands
                .into_iter()
                .flatten()
                .filter(|rec| rec.call_id.is_some()),
        );
    }
    assert_eq!(results.len(), 3, "{results:?}");
    for rec in &results {
        assert!(!holds_marker(&rec.payload), "plaintext result: {rec:?}");
        assert!(
            !header_holds_marker(&rec.headers),
            "plaintext header: {rec:?}"
        );
    }
    let with_enc = results
        .iter()
        .filter(|rec| rec.headers.iter().any(|(k, _)| k == headers::ENC))
        .count();
    // Every result command of an encrypted call carries truso-enc, an
    // empty payload (the rejection) included.
    assert_eq!(with_enc, 3, "{results:?}");
    let sealed_reason = results
        .iter()
        .filter(|rec| rec.reason.as_deref().is_some_and(|r| r.starts_with("enc:")))
        .count();
    assert_eq!(sealed_reason, 1, "{results:?}");
    assert_checked(&storage, &name, None).await;
}

// ---- Erase -----------------------------------------------------------------

/// Waits until the journal of `name` holds the `Erased` record of `agent`;
/// returns the journal then.
async fn erased_journal(storage: &Arc<dyn Storage>, name: &str, agent: &str) -> Vec<Envelope> {
    timeout(T, async {
        loop {
            let records = journal(storage, name).await;
            if records
                .iter()
                .any(|e| e.agent_id == agent && e.kind() == Kind::Erased)
            {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("no Erased record")
}

/// Waits until the dead letters of `name` hold `n` records of reason
/// `erased`; returns every dead letter then.
async fn dead_erased(storage: &Arc<dyn Storage>, name: &str, n: usize) -> Vec<DeadRecord> {
    timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(name).await.unwrap();
            if dead
                .iter()
                .filter(|d| d.reason == DeadReason::Erased)
                .count()
                >= n
            {
                return dead;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("no dead letter of reason erased")
}

/// The records of `agent` among `records`, in seq order.
fn records_of<'a>(records: &'a [Envelope], agent: &str) -> Vec<&'a Envelope> {
    let mut of: Vec<&Envelope> = records.iter().filter(|e| e.agent_id == agent).collect();
    of.sort_by_key(|e| e.seq);
    of
}

/// An agent id other than `agent` of `agent`'s partition.
fn neighbour_of(agent: &str) -> String {
    let p = partition_for(agent, PARTITIONS);
    (0..)
        .map(|i| format!("n{i}"))
        .find(|id| partition_for(id, PARTITIONS) == p)
        .unwrap()
}

/// The owner's local store is checked through its read API, not as raw
/// file bytes: the store file's freed pages are not zeroed, so the old
/// cell bytes of an erased agent may stay in the file until the pages are
/// reused (a documented limit of M2c).
#[tokio::test]
async fn after_erase_no_reader_yields_the_plaintext() {
    let f = fixture().await;
    let (storage, name, client) = setup("erase-readers").await;
    let dir = tempfile::tempdir().unwrap();
    let blobs = Arc::new(Recording::new());
    let server = ToolServer::start().await;
    let tool = HttpTool::new(LOOKUP, server.url(LOOKUP), Semantics::Idempotent, json!({})).unwrap();
    let node = Node::builder()
        .storage(f.storage())
        .state_dir(dir.path())
        .llm(Arc::new(FakeLlm::new()))
        .tool(Arc::new(tool))
        .blob_store(blobs.clone())
        .register::<Researcher>(
            AgentOptions::new(PARTITIONS)
                .name(&name)
                .tools([LOOKUP])
                .encrypted(true),
        )
        .build()
        .unwrap();
    let (stop_tx, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    let node = Running {
        stop: stop_tx,
        handle,
    };

    // The marker in a command and its event, an LLM response (one over the
    // blob threshold), a tool result, a failure reason and a dead-lettered
    // (panicking) command.
    let neighbour = neighbour_of("a");
    let p = partition_for("a", PARTITIONS);
    let ask = |text: String| Query::Ask { text };
    client.send_json("a", &ask(format!("ask {MARKER}"))).await;
    client.send_json("a", &ask(large_text())).await;
    let lookup = |tool: &str| Query::Lookup {
        tool: tool.into(),
        text: format!("find {MARKER}"),
    };
    client.send_json("a", &lookup(LOOKUP)).await;
    client
        .send_json("a", &lookup(&format!("lookup-{MARKER}")))
        .await;
    let boom = Query::Boom {
        text: format!("boom {MARKER}"),
    };
    client.send_json("a", &boom).await;
    client.send_json(&neighbour, &ask("hello".into())).await;
    let texts = texts_of(&client, "a", 4).await;
    assert!(texts.iter().all(|t| t.contains(MARKER)), "{texts:?}");
    assert_eq!(texts_of(&client, &neighbour, 1).await, ["echo: hello"]);
    let before = timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(&name).await.unwrap();
            if !dead.is_empty() {
                return journal(&storage, &name).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the panicking command was not dead-lettered");
    assert!(!blobs.puts.lock().unwrap().is_empty(), "nothing offloaded");

    client.erase("a").await.unwrap();
    let after = erased_journal(&storage, &name, "a").await;

    // The key is gone; the neighbour keeps its own.
    let keys = storage.keys().load(&name, p).await.unwrap();
    assert!(!keys.contains_key("a"), "the key of a is still stored");
    assert!(keys.contains_key(&neighbour));

    // The journal keeps the records, their kinds, seqs and timestamps, and
    // holds no plaintext; the last record of a is the Erased one.
    let (old, now) = (records_of(&before, "a"), records_of(&after, "a"));
    assert_eq!(now.len(), old.len() + 1);
    assert_eq!(now[..old.len()], old[..]);
    assert!(now.iter().enumerate().all(|(i, e)| e.seq == i as u64 + 1));
    assert_eq!(now.last().unwrap().kind(), Kind::Erased);
    for env in &now {
        assert!(!holds_marker(&env.payload), "plaintext payload: {env:?}");
        assert!(
            !env.reason.as_deref().is_some_and(|r| r.contains(MARKER)),
            "plaintext reason: {env:?}"
        );
    }
    for (bytes, _) in blobs.puts.lock().unwrap().iter() {
        assert!(!holds_marker(bytes), "plaintext blob");
    }

    // A command sent now is dead-lettered, and no dead letter holds plaintext.
    client.send_json("a", &ask(format!("again {MARKER}"))).await;
    let dead = dead_erased(&storage, &name, 1).await;
    for rec in &dead {
        assert!(
            !holds_marker(&rec.payload),
            "plaintext dead letter: {rec:?}"
        );
        assert!(
            !header_holds_marker(&rec.headers),
            "plaintext header: {rec:?}"
        );
    }
    // The neighbour still answers: a question asked after the erase (a
    // report of two texts is written only after it).
    client.send_json(&neighbour, &ask("again".into())).await;
    assert_eq!(
        texts_of(&client, &neighbour, 2).await,
        ["echo: hello", "echo: again"]
    );
    let journal_now = journal(&storage, &name).await;
    assert_eq!(
        records_of(&journal_now, "a").len(),
        now.len(),
        "a ran again"
    );

    // PostgreSQL blanks the agent's command rows; Kafka cannot rewrite a
    // record (its commands age out with the topic's retention).
    if !skip_unless(f, Backend::Postgres, "only PostgreSQL blanks command rows") {
        let commands = storage.reader().read_commands(&name, p).await.unwrap();
        let of_a: Vec<_> = commands
            .iter()
            .flatten()
            .filter(|rec| rec.agent_id == "a")
            .collect();
        assert!(of_a.len() >= 9, "{of_a:?}");
        for rec in of_a {
            assert!(rec.payload.is_empty(), "payload kept: {rec:?}");
            assert!(rec.headers.is_empty(), "headers kept: {rec:?}");
        }
    }
    stop(node).await;

    // The owner's local store, read through its own API: the agent's cell
    // is the erased marker, with no key id or quarantine entry, and no live
    // entry holds the marker.
    let store = RedbStore::open(&dir.path().join(&name).join(p.to_string())).unwrap();
    let cell = store.get(b"c/a").unwrap().expect("the erased marker cell");
    let cell: serde_json::Value = serde_json::from_slice(&cell).unwrap();
    assert_eq!(cell["erased"], true, "{cell}");
    assert_eq!(cell["state"], json!(State::default()), "{cell}");
    assert_eq!(cell["pending_calls"], json!({}), "{cell}");
    assert_eq!(cell["next_seq"], json!(now.len() + 1), "{cell}");
    assert_eq!(store.get(b"k/a").unwrap(), None);
    assert_eq!(store.get(b"q/a").unwrap(), None);
    for (key, value) in store.scan_prefix(b"").unwrap() {
        assert!(!holds_marker(&value), "plaintext under {key:?}");
    }
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}

/// Starts a [`Vault`] node of encrypted type `name` with `state_dir`, puts
/// texts holding [`MARKER`] in `a` and its neighbour, erases `a` and waits
/// for its `Erased` record and the neighbour's report. Returns the node,
/// the neighbour and the journal after the erase.
async fn erase_with_vault(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    state_dir: &Path,
) -> (Running, String, Vec<Envelope>) {
    let node = start(name, true, state_dir, None).await;
    let neighbour = neighbour_of("a");
    for agent in ["a", neighbour.as_str()] {
        client
            .send_json(agent, &put(format!("{agent} {MARKER}")))
            .await;
    }
    client.send_json(&neighbour, &Cmd::Report).await;
    reports(client, 1).await;
    client.erase("a").await.unwrap();
    let journal = erased_journal(storage, name, "a").await;
    (node, neighbour, journal)
}

/// Sends `a` a `Put` and the neighbour a `Report` on a node opened after
/// the erase; asserts the put is dead-lettered `erased`, the neighbour
/// reports its text and the journal of `a` is as `erased` left it.
async fn assert_still_erased(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    neighbour: &str,
    erased: &[Envelope],
) {
    client.send_json("a", &put(format!("again {MARKER}"))).await;
    client.send_json(neighbour, &Cmd::Report).await;
    let outs = reports(client, 2).await;
    assert_eq!(
        last_of(&outs, neighbour).texts,
        [format!("{neighbour} {MARKER}")]
    );
    let dead = dead_erased(storage, name, 1).await;
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].key.as_deref(), Some(&b"a"[..]));
    assert!(dead[0].payload.is_empty());
    let now = journal(storage, name).await;
    assert_eq!(records_of(&now, "a"), records_of(erased, "a"));
}

#[tokio::test]
async fn fresh_node_sees_the_agent_as_erased() {
    let (storage, name, client) = setup("erase-fresh").await;
    let first_dir = tempfile::tempdir().unwrap();
    let (node, neighbour, erased) =
        erase_with_vault(&storage, &name, &client, first_dir.path()).await;
    stop(node).await;

    // Another node, with an empty state dir: it replays the partition.
    let second_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, second_dir.path(), None).await;
    assert_still_erased(&storage, &name, &client, &neighbour, &erased).await;
    stop(node).await;
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn erase_survives_a_restart_of_the_owner() {
    let (storage, name, client) = setup("erase-restart").await;
    let dir = tempfile::tempdir().unwrap();
    let (node, neighbour, erased) = erase_with_vault(&storage, &name, &client, dir.path()).await;
    stop(node).await;

    // The same node again, with its state dir: the cell is restored erased.
    let node = start(&name, true, dir.path(), None).await;
    assert_still_erased(&storage, &name, &client, &neighbour, &erased).await;
    stop(node).await;
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn erase_of_an_unencrypted_type_is_refused_end_to_end() {
    let (storage, name, client) = setup("erase-refused").await;
    let dir = tempfile::tempdir().unwrap();
    let node = start(&name, false, dir.path(), None).await;
    client.send_json("a", &put("one")).await;
    client.erase("a").await.unwrap();
    client.send_json("a", &put("two")).await;
    client.send_json("a", &Cmd::Report).await;
    let outs = reports(&client, 1).await;
    stop(node).await;
    assert_eq!(last_of(&outs, "a").texts, ["one", "two"]);
    let records = journal(&storage, &name).await;
    let of_a = records_of(&records, "a");
    assert!(of_a.iter().all(|e| e.kind() != Kind::Erased));
    let refused: Vec<_> = of_a
        .iter()
        .filter(|e| e.kind() == Kind::InputRejected)
        .collect();
    assert_eq!(refused.len(), 1, "{of_a:?}");
    assert_eq!(refused[0].reason.as_deref(), Some("not_encrypted"));
    assert!(storage.reader().read_dead(&name).await.unwrap().is_empty());
    assert_checked(&storage, &name, None).await;
}

// ---- Key loss --------------------------------------------------------------

/// The runtime's log lines that name an agent type, captured process-wide:
/// each line's fields, its message under `message`.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<HashMap<String, String>>>>);

impl Log {
    /// The process-wide instance, installed as the global subscriber's only
    /// layer on first use.
    fn global() -> &'static Log {
        static GLOBAL: OnceLock<Log> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let log = Log::default();
            let subscriber = tracing_subscriber::registry().with(log.clone());
            tracing::subscriber::set_global_default(subscriber).expect("set global subscriber");
            log
        })
    }

    /// The lines of agent type `name` whose message starts with `message`.
    fn lines(&self, name: &str, message: &str) -> Vec<HashMap<String, String>> {
        let lines = self.0.lock().unwrap();
        lines
            .iter()
            .filter(|l| l.get("agent_type").map(String::as_str) == Some(name))
            .filter(|l| l["message"].starts_with(message))
            .cloned()
            .collect()
    }

    /// The agents of agent type `name` reported quarantined so far, with
    /// the key id each report names, in report order.
    fn quarantined(&self, name: &str) -> Vec<(String, String)> {
        self.lines(name, "key of an encrypted agent is missing")
            .into_iter()
            .map(|l| (l["agent"].clone(), l["key_id"].clone()))
            .collect()
    }
}

/// The fields of one log line, as text.
#[derive(Default)]
struct Fields(HashMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> Layer<S> for Log {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        if fields.0.contains_key("agent_type") && fields.0.contains_key("message") {
            self.0.lock().unwrap().push(fields.0);
        }
    }
}

/// Starts a [`Vault`] node of encrypted type `name` with `state_dir`, puts
/// a text holding [`MARKER`] in `a` and its neighbour, waits for the
/// neighbour's report and stops the node; then deletes the key of `a` out
/// of band, leaving the command position as it is. Returns the neighbour,
/// the deleted key and the journal then.
async fn lose_key(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    state_dir: &Path,
) -> (String, AgentKey, Vec<Envelope>) {
    Log::global();
    let node = start(name, true, state_dir, None).await;
    let neighbour = neighbour_of("a");
    for agent in ["a", neighbour.as_str()] {
        client
            .send_json(agent, &put(format!("{agent} {MARKER}")))
            .await;
    }
    client.send_json(&neighbour, &Cmd::Report).await;
    reports(client, 1).await;
    stop(node).await;

    let p = partition_for("a", PARTITIONS);
    let key = storage.keys().load(name, p).await.unwrap()["a"].clone();
    change_keys(storage.as_ref(), name, PARTITIONS, p, |w| w.delete_key("a")).await;
    let keys = storage.keys().load(name, p).await.unwrap();
    assert!(!keys.contains_key("a"), "the key of a is still stored");
    assert!(keys.contains_key(&neighbour));
    (neighbour, key, journal(storage, name).await)
}

/// Waits until the dead letters of `name` hold `n` records of reason
/// `key_missing`; returns those.
async fn dead_key_missing(storage: &Arc<dyn Storage>, name: &str, n: usize) -> Vec<DeadRecord> {
    timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(name).await.unwrap();
            let missing: Vec<DeadRecord> = dead
                .into_iter()
                .filter(|d| d.reason == DeadReason::KeyMissing)
                .collect();
            if missing.len() >= n {
                return missing;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("no dead letter of reason key_missing")
}

/// On a node opened after `a` lost `key`: sends `a` a `Put` and the
/// neighbour a `Report`, `reported` reports having been emitted before;
/// asserts the put is dead-lettered `key_missing` without content, the
/// neighbour reports its text, `a` got no new key and no journal record
/// after `before`, and the node logged `a` as quarantined, with the key's
/// id, and no other agent.
async fn assert_quarantined(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    neighbour: &str,
    key: &AgentKey,
    before: &[Envelope],
    reported: usize,
) {
    client.send_json("a", &put(format!("again {MARKER}"))).await;
    client.send_json(neighbour, &Cmd::Report).await;
    let outs = reports(client, reported + 1).await;
    assert_eq!(
        last_of(&outs, neighbour).texts,
        [format!("{neighbour} {MARKER}")]
    );
    let dead = dead_key_missing(storage, name, 1).await;
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].key.as_deref(), Some(&b"a"[..]));
    assert!(dead[0].payload.is_empty(), "{:?}", dead[0]);
    assert!(!header_holds_marker(&dead[0].headers), "{:?}", dead[0]);
    let p = partition_for("a", PARTITIONS);
    let keys = storage.keys().load(name, p).await.unwrap();
    assert!(!keys.contains_key("a"), "a new key for a");
    let now = journal(storage, name).await;
    assert_eq!(records_of(&now, "a"), records_of(before, "a"));
    let quarantined = Log::global().quarantined(name);
    assert!(!quarantined.is_empty(), "no quarantine logged");
    for (agent, key_id) in &quarantined {
        assert_eq!((agent.as_str(), key_id.as_str()), ("a", key.id()));
    }
}

#[tokio::test]
async fn lost_key_quarantines_only_that_agent() {
    let (storage, name, client) = setup("lost-key").await;
    let dir = tempfile::tempdir().unwrap();
    let (neighbour, key, before) = lose_key(&storage, &name, &client, dir.path()).await;
    // The same node again, with its state dir: the cell of a is intact.
    let node = start(&name, true, dir.path(), None).await;
    assert_quarantined(&storage, &name, &client, &neighbour, &key, &before, 1).await;
    stop(node).await;
    assert_checked_without_key_of(&storage, &name, "a").await;
}

#[tokio::test]
async fn lost_key_on_a_fresh_node_quarantines_too() {
    let (storage, name, client) = setup("lost-key-fresh").await;
    let first_dir = tempfile::tempdir().unwrap();
    let (neighbour, key, before) = lose_key(&storage, &name, &client, first_dir.path()).await;
    // Another node, with an empty state dir: it replays the partition.
    let second_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, second_dir.path(), None).await;
    assert_quarantined(&storage, &name, &client, &neighbour, &key, &before, 1).await;
    stop(node).await;
    assert_checked_without_key_of(&storage, &name, "a").await;
}

/// Sends `agent` a `Report`; returns its texts from the report, waiting
/// for `n` reports in all.
async fn report_of(client: &CommandClient, agent: &str, n: usize) -> Vec<String> {
    client.send_json(agent, &Cmd::Report).await;
    let outs = reports(client, n).await;
    last_of(&outs, agent).texts
}

#[tokio::test]
async fn restoring_the_key_runs_the_agent_again() {
    let (storage, name, client) = setup("lost-key-restored").await;
    let intact_dir = tempfile::tempdir().unwrap();
    let (neighbour, key, before) = lose_key(&storage, &name, &client, intact_dir.path()).await;
    // A fresh node while the key is missing: it folds a without its
    // payloads, and keeps the hollow cell in its store.
    let hollow_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, hollow_dir.path(), None).await;
    assert_quarantined(&storage, &name, &client, &neighbour, &key, &before, 1).await;
    stop(node).await;
    assert_checked_without_key_of(&storage, &name, "a").await;
    let reported = Log::global().quarantined(&name).len();

    // The operator restores the key.
    let p = partition_for("a", PARTITIONS);
    change_keys(storage.as_ref(), &name, PARTITIONS, p, |w| {
        w.put_key("a", &key)
    })
    .await;
    let earlier = format!("a {MARKER}");

    // The node with the intact cell runs a again.
    let node = start(&name, true, intact_dir.path(), None).await;
    client.send_json("a", &put("after")).await;
    assert_eq!(
        report_of(&client, "a", 3).await,
        [earlier.clone(), "after".to_owned()]
    );
    stop(node).await;

    // The node that holds a hollow cell wipes its store and replays.
    let node = start(&name, true, hollow_dir.path(), None).await;
    assert_eq!(
        report_of(&client, "a", 4).await,
        [earlier.clone(), "after".to_owned()]
    );
    stop(node).await;
    let wiped = Log::global().lines(&name, "store wiped");
    assert_eq!(wiped.len(), 1, "{wiped:?}");
    assert_eq!(
        wiped[0]["reason"],
        "key of quarantined agent a is present again"
    );
    assert_eq!(
        Log::global().quarantined(&name).len(),
        reported,
        "a quarantined again"
    );

    // The key was not replaced, and every record of a names it.
    let keys = storage.keys().load(&name, p).await.unwrap();
    assert_eq!(keys["a"].id(), key.id());
    let records = journal(&storage, &name).await;
    let of_a = records_of(&records, "a");
    assert!(of_a.len() > before.iter().filter(|e| e.agent_id == "a").count());
    for env in of_a {
        if let Some(enc) = &env.encryption {
            assert_eq!(enc.key_id, key.id(), "{env:?}");
        }
    }
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn erase_of_a_quarantined_agent_end_to_end() {
    let (storage, name, client) = setup("lost-key-erase").await;
    let dir = tempfile::tempdir().unwrap();
    let (neighbour, _key, before) = lose_key(&storage, &name, &client, dir.path()).await;
    let node = start(&name, true, dir.path(), None).await;
    client.erase("a").await.unwrap();
    let erased = erased_journal(&storage, &name, "a").await;
    let (old, now) = (records_of(&before, "a"), records_of(&erased, "a"));
    assert_eq!(now.len(), old.len() + 1);
    assert_eq!(now[..old.len()], old[..]);
    assert_eq!(now.last().unwrap().seq, old.len() as u64 + 1);
    assert_still_erased(&storage, &name, &client, &neighbour, &erased).await;
    stop(node).await;
    let dead = storage.reader().read_dead(&name).await.unwrap();
    assert!(
        dead.iter().all(|d| d.reason != DeadReason::KeyMissing),
        "{dead:?}"
    );
    let p = partition_for("a", PARTITIONS);
    assert!(
        !storage
            .keys()
            .load(&name, p)
            .await
            .unwrap()
            .contains_key("a")
    );
    assert_checked(&storage, &name, None).await;
}

// ---- Mixed history and large payloads ----------------------------------------

/// Records written before the type was switched to encrypted stay
/// plaintext and are not erased (a documented limit of M2c, asserted here
/// so the documentation stays true); the records written after the switch,
/// and everything after the erase, hold no plaintext.
#[tokio::test]
async fn mixed_history_agent_is_erased_as_documented() {
    let (storage, name, client) = setup("enc-mixed").await;
    let dir = tempfile::tempdir().unwrap();
    let node = start(&name, false, dir.path(), None).await;
    client.send_json("a", &put(format!("old {MARKER}"))).await;
    client.send_json("a", &Cmd::Report).await;
    reports(&client, 1).await;
    stop(node).await;
    let before = journal(&storage, &name).await;
    let old: Vec<Envelope> = records_of(&before, "a").into_iter().cloned().collect();
    assert!(old.iter().all(|e| e.encryption.is_none()), "{old:?}");
    assert!(agents_with_keys(&storage, &name).await.is_empty());

    // The flag is turned on, on the same node: a gets its key now.
    let node = start(&name, true, dir.path(), None).await;
    client.send_json("a", &put(format!("new {MARKER}"))).await;
    client.send_json("a", &Cmd::Report).await;
    let outs = reports(&client, 2).await;
    assert_eq!(
        last_of(&outs, "a").texts,
        [format!("old {MARKER}"), format!("new {MARKER}")]
    );
    assert_eq!(
        agents_with_keys(&storage, &name).await,
        BTreeSet::from(["a".to_owned()])
    );
    client.erase("a").await.unwrap();
    let after = erased_journal(&storage, &name, "a").await;
    client.send_json("a", &put(format!("again {MARKER}"))).await;
    dead_erased(&storage, &name, 1).await;
    stop(node).await;

    let now = records_of(&after, "a");
    assert_eq!(now.last().unwrap().kind(), Kind::Erased);
    assert_eq!(records_of(&journal(&storage, &name).await, "a"), now);
    // The old records are kept as they were: plaintext, the marker included.
    let kept: Vec<Envelope> = now[..old.len()].iter().map(|e| (*e).clone()).collect();
    assert_eq!(kept, old);
    assert!(old.iter().any(|e| holds_marker(&e.payload)), "{old:?}");
    // The records written after the switch are sealed under the deleted key.
    let new = &now[old.len()..];
    assert!(new.iter().any(|e| e.encryption.is_some()), "{new:?}");
    for env in new {
        assert!(!holds_marker(&env.payload), "plaintext payload: {env:?}");
        if !env.payload.is_empty() || env.reason.is_some() {
            assert!(env.encryption.is_some(), "unencrypted record: {env:?}");
        }
    }
    assert!(agents_with_keys(&storage, &name).await.is_empty());
    assert_checked(&storage, &name, None).await;
}

/// Bytes of the large event: 5 MiB.
const LARGE_EVENT: usize = 5 * 1024 * 1024;

/// A 5 MiB event of an encrypted type goes to the blob store sealed and
/// comes back whole on a node that replays the partition from nothing.
#[tokio::test]
async fn large_payload_round_trip_encrypted() {
    let (storage, name, client) = setup("enc-large").await;
    let blobs = Arc::new(Recording::new());
    let first_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, first_dir.path(), Some(blobs.clone())).await;
    client
        .send_json("a", &Cmd::Fill { bytes: LARGE_EVENT })
        .await;
    client.send_json("a", &put(format!("small {MARKER}"))).await;
    client.send_json("a", &Cmd::Digest).await;
    let first = client.outputs::<Digest>(1, T).await;
    stop(node).await;
    assert_eq!(first.len(), 1, "{first:?}");
    let expected = Digest::of(&[marker_text(LARGE_EVENT), format!("small {MARKER}")]);
    assert_eq!(first[0].2, expected);
    {
        let puts = blobs.puts.lock().unwrap();
        assert!(
            puts.iter().any(|(bytes, _)| bytes.len() >= LARGE_EVENT),
            "the large event was not offloaded"
        );
        for (bytes, media_type) in puts.iter() {
            assert!(!holds_marker(bytes), "plaintext blob");
            assert_eq!(media_type, "application/octet-stream");
        }
    }
    for env in journal(&storage, &name).await {
        assert!(!holds_marker(&env.payload), "plaintext payload: {env:?}");
    }

    // Another node, with an empty state dir: it fetches and opens the blob.
    let second_dir = tempfile::tempdir().unwrap();
    let node = start(&name, true, second_dir.path(), Some(blobs.clone())).await;
    client.send_json("a", &Cmd::Digest).await;
    let all = client.outputs::<Digest>(2, T).await;
    stop(node).await;
    assert_eq!(all.len(), 2, "{all:?}");
    assert!(all.iter().all(|(_, _, d)| *d == expected), "{all:?}");
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}
