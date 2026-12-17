//! Per-agent encryption of the journal and its blobs (M2c), on the storage
//! of `TRUSO_TEST_STORAGE`: what an encrypted type stores holds no
//! plaintext, an unencrypted type is unchanged, and encrypted partitions
//! replay on a fresh node, with or without the flag.

use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_blob::{BlobError, BlobRef, BlobStore, ObjectBlobStore};
use truso_core::{Agent, Ctx, Decision, Envelope, Input};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_storage::{Storage, partition_for};
use truso_testkit::{CommandClient, StorageFixture};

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

/// An agent that keeps the text of each `Put` and emits all of it on `Report`.
struct Vault;

#[derive(Serialize, Deserialize)]
enum Cmd {
    Put { text: String },
    Report,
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
        if !env.payload.is_empty() || env.blob.is_some() {
            assert!(env.encryption.is_some(), "unencrypted record: {env:?}");
        }
    }
    // The undecodable command was journaled as rejected, with a reason.
    assert!(records.iter().any(|e| e.reason.is_some()));
    let puts = blobs.puts.lock().unwrap();
    assert!(!puts.is_empty(), "the large event was not offloaded");
    for (bytes, media_type) in puts.iter() {
        assert!(!holds_marker(bytes), "plaintext blob");
        assert_eq!(media_type, "application/octet-stream");
    }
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
    let puts = blobs.puts.lock().unwrap();
    assert!(!puts.is_empty());
    for (bytes, media_type) in puts.iter() {
        assert!(holds_marker(bytes));
        assert_eq!(media_type, "application/json");
    }
}

#[tokio::test]
async fn fresh_node_replays_an_encrypted_partition() {
    let (_, name, client) = setup("enc-replay").await;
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
}
