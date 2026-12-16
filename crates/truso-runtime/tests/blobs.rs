//! Journal payloads in the blob store (decision 038), on the storage of
//! `TRUSO_TEST_STORAGE`: offloaded before commit, resolved on replay.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_blob::{BlobError, BlobStore, ObjectBlobStore};
use truso_core::{Agent, Ctx, Decision, Envelope, Input, Kind};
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
/// One megabyte of event text.
const MB: usize = 1_000_000;

/// An agent whose `Grow` command records an event of `len` copies of `fill`,
/// which its state keeps. Every command emits a [`Summary`] of the state.
struct Hoard;

#[derive(Serialize, Deserialize)]
enum Cmd {
    Grow {
        len: usize,
        fill: char,
    },
    Report,
    /// Accepted without an event: only its `InputReceived` record holds it.
    Note {
        text: String,
    },
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct State {
    texts: Vec<String>,
}

/// What a [`Hoard`] holds: its event count, their total length and an
/// FNV-1a digest of their bytes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Summary {
    events: usize,
    bytes: usize,
    digest: u64,
}

fn summary(state: &State) -> Summary {
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in state.texts.iter().flat_map(|t| t.bytes().chain([0])) {
        digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    Summary {
        events: state.texts.len(),
        bytes: state.texts.iter().map(String::len).sum(),
        digest,
    }
}

impl Agent for Hoard {
    const TYPE: &'static str = "hoard";
    type State = State;
    type Command = Cmd;
    type Event = String;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<String> {
        match input {
            Input::Command(Cmd::Grow { len, fill }) => {
                let text: String = std::iter::repeat_n(fill, len).collect();
                let mut after = state.clone();
                after.texts.push(text.clone());
                ctx.emit(&summary(&after));
                Decision::Accept(vec![text])
            }
            Input::Command(Cmd::Note { .. }) => Decision::Accept(vec![]),
            Input::Command(Cmd::Report) => {
                ctx.emit(&summary(state));
                Decision::Accept(vec![])
            }
            _ => Decision::Reject("commands only".into()),
        }
    }

    fn apply(state: &mut State, event: &String) {
        state.texts.push(event.clone());
    }
}

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// Sets up a new agent type and returns a storage instance for clients and
/// readers, its name, a client and a directory for a local blob store.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient, tempfile::TempDir) {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client, tempfile::tempdir().unwrap())
}

/// A local blob store in `dir`: a new instance, as a restarted node has.
fn local(dir: &Path) -> Arc<dyn BlobStore> {
    Arc::new(ObjectBlobStore::local(dir).unwrap())
}

/// Starts a node running [`Hoard`] as agent type `name` on `storage`, with
/// `blobs` as its blob store, if any, and an in-memory state store, so that
/// every start replays the whole journal.
fn start(storage: Arc<dyn Storage>, name: &str, blobs: Option<Arc<dyn BlobStore>>) -> Running {
    let mut builder = Node::builder()
        .storage(storage)
        .register::<Hoard>(AgentOptions::new(PARTITIONS).name(name));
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

/// The error the node stops with on its own.
async fn failure(node: Running) -> RuntimeError {
    let ended = timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap();
    // Keep the stop channel open until the node has ended.
    drop(node.stop);
    ended.expect_err("node stopped without an error")
}

/// The summary in agent `a`'s output with the highest seq, waiting for
/// `expected` outputs in all.
async fn last_summary(client: &CommandClient, expected: usize) -> Summary {
    let outs = client.outputs::<Summary>(expected, T).await;
    assert_eq!(outs.len(), expected, "outputs: {outs:?}");
    outs.into_iter()
        .filter(|(agent, _, _)| agent == "a")
        .max_by_key(|(_, seq, _)| *seq)
        .map(|(_, _, s)| s)
        .expect("an output of agent a")
}

/// Agent `a`'s journal records, in seq order.
async fn journal_of_a(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
    let p = partition_for("a", PARTITIONS);
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == "a")
        .collect()
}

/// Agent `a`'s only event record.
async fn event_of_a(storage: &Arc<dyn Storage>, name: &str) -> Envelope {
    let events: Vec<Envelope> = journal_of_a(storage, name)
        .await
        .into_iter()
        .filter(|env| env.kind() == Kind::Event)
        .collect();
    assert_eq!(events.len(), 1, "{events:?}");
    events.into_iter().next().unwrap()
}

/// The file a local blob store in `dir` keeps the payload of `env` in.
fn blob_file(dir: &Path, env: &Envelope) -> PathBuf {
    let blob = env.blob.as_ref().expect("the record holds a reference");
    let hex: String = blob.hash.iter().map(|b| format!("{b:02x}")).collect();
    dir.join("blobs").join(&hex[..2]).join(hex)
}

/// Runs a node with a blob store in `dir` that records one event of
/// `len` bytes for agent `a`, then stops it. Returns the event record.
async fn record_one_event(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    dir: &Path,
    len: usize,
) -> Envelope {
    let node = start(fixture().await.storage(), name, Some(local(dir)));
    client.send_json("a", &Cmd::Grow { len, fill: 'm' }).await;
    assert_eq!(last_summary(client, 1).await.bytes, len);
    stop(node).await;
    event_of_a(storage, name).await
}

#[tokio::test]
async fn agent_with_a_1_mb_event_survives_a_full_replay() {
    let (storage, name, client, dir) = setup("blob-replay").await;
    let node = start(fixture().await.storage(), &name, Some(local(dir.path())));
    client
        .send_json("a", &Cmd::Grow { len: MB, fill: 'a' })
        .await;
    client
        .send_json("a", &Cmd::Grow { len: 10, fill: 'b' })
        .await;
    client.send_json("a", &Cmd::Report).await;
    let before = last_summary(&client, 3).await;
    assert_eq!((before.events, before.bytes), (2, MB + 10));
    stop(node).await;
    let events: Vec<Envelope> = journal_of_a(&storage, &name)
        .await
        .into_iter()
        .filter(|env| env.kind() == Kind::Event)
        .collect();
    assert!(events[0].blob.is_some(), "the 1 MB event was not offloaded");
    assert!(events[1].blob.is_none(), "the small event was offloaded");

    // A new node, a new blob store instance on the same directory and an
    // empty state store: the state is rebuilt from journal and blobs alone.
    let node = start(fixture().await.storage(), &name, Some(local(dir.path())));
    client.send_json("a", &Cmd::Report).await;
    let after = last_summary(&client, 4).await;
    stop(node).await;
    assert_eq!(after, before);
}

#[tokio::test]
async fn missing_blob_stops_the_partition_from_opening() {
    let (storage, name, client, dir) = setup("blob-missing").await;
    let event = record_one_event(&storage, &name, &client, dir.path(), 100_000).await;
    std::fs::remove_file(blob_file(dir.path(), &event)).unwrap();

    let node = start(fixture().await.storage(), &name, Some(local(dir.path())));
    let err = failure(node).await;
    assert!(
        matches!(&err, RuntimeError::Blob { agent_id, seq, source: BlobError::NotFound { .. } }
            if agent_id == "a" && *seq == event.seq),
        "{err:?}"
    );
}

#[tokio::test]
async fn corrupt_blob_stops_the_partition_from_opening() {
    let (storage, name, client, dir) = setup("blob-corrupt").await;
    let event = record_one_event(&storage, &name, &client, dir.path(), 100_000).await;
    let file = blob_file(dir.path(), &event);
    let mut bytes = std::fs::read(&file).unwrap();
    // Same length, other bytes: only the hash check notices.
    bytes[1] = b'z';
    std::fs::write(&file, bytes).unwrap();

    let node = start(fixture().await.storage(), &name, Some(local(dir.path())));
    let err = failure(node).await;
    assert!(
        matches!(&err, RuntimeError::Blob { agent_id, seq, source: BlobError::Corrupt { .. } }
            if agent_id == "a" && *seq == event.seq),
        "{err:?}"
    );
}

#[tokio::test]
async fn journal_record_with_a_ref_and_no_blob_store_is_an_error() {
    let (storage, name, client, dir) = setup("blob-no-store").await;
    let event = record_one_event(&storage, &name, &client, dir.path(), 100_000).await;

    let node = start(fixture().await.storage(), &name, None);
    let err = failure(node).await;
    assert!(
        matches!(&err, RuntimeError::Blob { agent_id, seq, source: BlobError::Config(_) }
            if agent_id == "a" && *seq == event.seq),
        "{err:?}"
    );
}

#[tokio::test]
async fn stored_record_of_an_offloaded_event_is_small() {
    let (storage, name, client, dir) = setup("blob-small").await;
    let event = record_one_event(&storage, &name, &client, dir.path(), MB).await;

    assert!(event.payload.is_empty(), "payload left in the record");
    assert_eq!(event.payload_codec, "json");
    let blob = event.blob.as_ref().unwrap();
    let original = serde_json::to_vec(&"m".repeat(MB)).unwrap();
    assert_eq!(blob.size, original.len() as u64);
    assert_eq!(blob.media_type, "application/json");
    let stored = event.encode_to_vec().len();
    assert!(stored < 1024, "stored record is {stored} bytes");
    assert!(blob_file(dir.path(), &event).exists());
}

#[tokio::test]
async fn event_over_the_backend_limit_is_stored_with_a_blob_store() {
    let (storage, name, client, dir) = setup("blob-limit").await;
    // The node's storage refuses records over 256 KiB.
    let limited = fixture().await.storage_with_record_limit(256 * 1024);
    let node = start(limited, &name, Some(local(dir.path())));
    client
        .send_json("a", &Cmd::Grow { len: MB, fill: 'l' })
        .await;
    assert_eq!(last_summary(&client, 1).await.bytes, MB);
    stop(node).await;

    let dead = timeout(T, storage.reader().read_dead(&name))
        .await
        .expect("dead-letter read did not reach the end")
        .unwrap();
    assert!(dead.is_empty(), "dead-lettered: {dead:?}");
    let event = event_of_a(&storage, &name).await;
    assert!(event.blob.is_some() && event.payload.is_empty());
}

#[tokio::test]
async fn blob_of_a_record_replay_does_not_read_is_not_fetched() {
    let (storage, name, client, dir) = setup("blob-not-read").await;
    let node = start(fixture().await.storage(), &name, Some(local(dir.path())));
    let text = "n".repeat(100_000);
    client.send_json("a", &Cmd::Note { text }).await;
    client.send_json("a", &Cmd::Report).await;
    let before = last_summary(&client, 1).await;
    stop(node).await;
    let journal = journal_of_a(&storage, &name).await;
    let note = &journal[0];
    assert_eq!(note.kind(), Kind::InputReceived);
    std::fs::remove_file(blob_file(dir.path(), note)).unwrap();

    // The partition opens: an `InputReceived` payload is not read on replay.
    let node = start(fixture().await.storage(), &name, Some(local(dir.path())));
    client.send_json("a", &Cmd::Report).await;
    let after = last_summary(&client, 2).await;
    stop(node).await;
    assert_eq!(after, before);
}
