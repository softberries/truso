//! Journal payloads in the blob store (decision 038), on the storage of
//! `TRUSO_TEST_STORAGE`: offloaded before commit, resolved on replay; tool
//! results delivered as blob references; the journal checker with and
//! without the blob store.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_blob::{BlobError, BlobRef, BlobStore, ObjectBlobStore};
use truso_core::{Agent, Ctx, Decision, Envelope, Input, Kind, ToolOutcome};
use truso_effects::{HttpTool, Semantics};
use truso_runtime::{AgentOptions, BlobOptions, Node, RuntimeError};
use truso_storage::{Storage, partition_for};
use truso_testkit::{
    Behaviour, CommandClient, JournalChecker, StorageFixture, ToolServer, Violation,
};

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
    start_with(storage, name, blobs, BlobOptions::default())
}

/// As [`start`], with the blob store's options `opts`.
fn start_with(
    storage: Arc<dyn Storage>,
    name: &str,
    blobs: Option<Arc<dyn BlobStore>>,
    opts: BlobOptions,
) -> Running {
    let mut builder = Node::builder()
        .storage(storage)
        .blob_options(opts)
        .register::<Hoard>(AgentOptions::new(PARTITIONS).name(name));
    if let Some(blobs) = blobs {
        builder = builder.blob_store(blobs);
    }
    spawn(builder.build().unwrap())
}

/// Runs `node` in a spawned task.
fn spawn(node: Node) -> Running {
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

/// The tool [`Fetcher`] calls.
const BIG_TOOL: &str = "big";
/// Bytes of the string the big tool returns: 5 MiB.
const FIVE_MB: usize = 5 * 1024 * 1024;

/// An agent that calls [`BIG_TOOL`] for every command and, when its result
/// arrives, records and emits the SHA-256 and the length of the string it
/// returned.
struct Fetcher;

/// What [`Fetcher`] makes of a tool result.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Digest {
    /// SHA-256 of the string, as hex; empty if the result was not a string.
    sha256: String,
    /// Length of the string in bytes.
    len: usize,
    /// Why the call did not return a value, if it did not.
    failed: Option<String>,
}

impl Agent for Fetcher {
    const TYPE: &'static str = "fetcher";
    type State = Vec<Digest>;
    type Command = Value;
    type Event = Digest;

    fn handle(_state: &Vec<Digest>, input: Input<Value>, ctx: &mut Ctx) -> Decision<Digest> {
        match input {
            Input::Command(_) => {
                ctx.call_tool(BIG_TOOL, &json!({}));
                Decision::Accept(vec![])
            }
            Input::ToolResult(result) => {
                let digest = match result.outcome {
                    ToolOutcome::Ok(Value::String(text)) => Digest {
                        sha256: BlobRef::of(text.as_bytes(), "").hex(),
                        len: text.len(),
                        failed: None,
                    },
                    other => Digest {
                        sha256: String::new(),
                        len: 0,
                        failed: Some(format!("{other:?}")),
                    },
                };
                ctx.emit(&digest);
                Decision::Accept(vec![digest])
            }
            _ => Decision::Reject("commands and tool results only".into()),
        }
    }

    fn apply(state: &mut Vec<Digest>, event: &Digest) {
        state.push(event.clone());
    }
}

/// Every blob object a local blob store in `dir` holds.
fn blob_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(prefixes) = std::fs::read_dir(dir.join("blobs")) else {
        return files;
    };
    for prefix in prefixes {
        for file in std::fs::read_dir(prefix.unwrap().path()).unwrap() {
            files.push(file.unwrap().path());
        }
    }
    files
}

#[tokio::test]
async fn tool_result_of_5_mb_reaches_the_agent() {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name("blob-tool"));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    let dir = tempfile::tempdir().unwrap();
    let server = ToolServer::start().await;
    server.respond(BIG_TOOL, Behaviour::Big(FIVE_MB));
    let tool = HttpTool::new(
        BIG_TOOL,
        server.url(BIG_TOOL),
        Semantics::Idempotent,
        json!({}),
    )
    .unwrap()
    .max_response_bytes(FIVE_MB + 2);
    let node = Node::builder()
        .storage(f.storage())
        .blob_store(local(dir.path()))
        .tool(Arc::new(tool))
        .register::<Fetcher>(AgentOptions::new(PARTITIONS).name(&name).tools([BIG_TOOL]))
        .build()
        .unwrap();
    let node = spawn(node);
    client.send_json("a", &json!({})).await;
    let outs = client.outputs::<Digest>(1, T).await;
    stop(node).await;

    let expected = "x".repeat(FIVE_MB);
    assert_eq!(
        outs.iter().map(|(_, _, d)| d.clone()).collect::<Vec<_>>(),
        [Digest {
            sha256: BlobRef::of(expected.as_bytes(), "").hex(),
            len: FIVE_MB,
            failed: None,
        }]
    );
    // The `ToolResult` record carries a reference to the result's JSON.
    let journal = journal_of_a(&storage, &name).await;
    let results: Vec<&Envelope> = journal
        .iter()
        .filter(|env| env.kind() == Kind::ToolResult)
        .collect();
    assert_eq!(results.len(), 1, "{journal:?}");
    let json = serde_json::to_vec(&expected).unwrap();
    let wire = results[0].blob.as_ref().expect("a blob reference");
    assert!(results[0].payload.is_empty());
    assert_eq!(wire.hash, BlobRef::of(&json, "application/json").hash);
    assert_eq!(wire.size, json.len() as u64);
    // One blob object: the command's and the record's blob are the same
    // content, and nothing else was large.
    let files = blob_files(dir.path());
    assert_eq!(files, [blob_file(dir.path(), results[0])]);
    let dead = timeout(T, storage.reader().read_dead(&name))
        .await
        .unwrap()
        .unwrap();
    assert!(dead.is_empty(), "dead-lettered: {dead:?}");

    // The checker agrees, with the blob store; C5 on the resolved journal.
    let store = ObjectBlobStore::local(dir.path()).unwrap();
    JournalChecker::check_with_blobs(storage.as_ref(), &name, PARTITIONS, &store)
        .await
        .unwrap()
        .assert_clean();
    let mut journal = journal;
    JournalChecker::resolve(&store, &mut journal).await.unwrap();
    let idempotent = BTreeSet::from([BIG_TOOL.to_owned()]);
    let violations = JournalChecker::check_tools(&journal, &server.invocations(), &idempotent);
    assert_eq!(violations, []);
}

/// Runs a [`Hoard`] node whose blob threshold is 16 bytes, so that events,
/// inputs and `OutputEmitted` records go to the blob store in `dir`, for
/// two agents; stops it once their outputs are out.
async fn small_threshold_history(name: &str, client: &CommandClient, dir: &Path) {
    let opts = BlobOptions { threshold: 16 };
    let node = start_with(fixture().await.storage(), name, Some(local(dir)), opts);
    client
        .send_json("a", &Cmd::Grow { len: 40, fill: 'c' })
        .await;
    client
        .send_json("b", &Cmd::Grow { len: 3, fill: 'd' })
        .await;
    client.send_json("a", &Cmd::Report).await;
    assert_eq!(last_summary(client, 3).await.bytes, 40);
    stop(node).await;
}

#[tokio::test]
async fn checker_with_blobs_is_clean() {
    let (storage, name, client, dir) = setup("blob-check").await;
    small_threshold_history(&name, &client, dir.path()).await;
    let journal = journal_of_a(&storage, &name).await;
    assert!(
        journal
            .iter()
            .any(|e| e.kind() == Kind::OutputEmitted && e.blob.is_some()),
        "no output record was offloaded: {journal:?}"
    );

    let store = ObjectBlobStore::local(dir.path()).unwrap();
    JournalChecker::check_with_blobs(storage.as_ref(), &name, PARTITIONS, &store)
        .await
        .unwrap()
        .assert_clean();
}

#[tokio::test]
async fn checker_without_blobs_reports_unresolved_blob() {
    let (storage, name, client, dir) = setup("blob-check-no").await;
    small_threshold_history(&name, &client, dir.path()).await;
    let mut offloaded = Vec::new();
    for p in 0..PARTITIONS {
        let records = timeout(T, storage.reader().read_partition(&name, p, 0))
            .await
            .unwrap()
            .unwrap();
        offloaded.extend(
            records
                .into_iter()
                .map(|(_, env)| env)
                .filter(|env| env.blob.is_some()),
        );
    }
    assert!(!offloaded.is_empty());

    let report = JournalChecker::check(storage.as_ref(), &name, PARTITIONS)
        .await
        .unwrap();
    let unresolved: BTreeSet<(String, u64)> = report
        .violations
        .iter()
        .filter_map(|v| match v {
            Violation::UnresolvedBlob { agent, seq } => Some((agent.clone(), *seq)),
            _ => None,
        })
        .collect();
    let expected: BTreeSet<(String, u64)> = offloaded
        .iter()
        .map(|env| (env.agent_id.clone(), env.seq))
        .collect();
    assert_eq!(unresolved, expected);
    // A blob store without the blobs leaves them unresolved too.
    let empty = tempfile::tempdir().unwrap();
    let store = ObjectBlobStore::local(empty.path()).unwrap();
    let report = JournalChecker::check_with_blobs(storage.as_ref(), &name, PARTITIONS, &store)
        .await
        .unwrap();
    assert!(
        report
            .violations
            .iter()
            .any(|v| matches!(v, Violation::UnresolvedBlob { .. })),
        "{report:?}"
    );
}
