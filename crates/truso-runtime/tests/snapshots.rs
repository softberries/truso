//! Snapshots and the partition watermark (M3a) end to end, on the storage
//! of `TRUSO_TEST_STORAGE`, through the public API only. Every node uses
//! the memory store, so each start recovers a partition without a local
//! store: from the snapshots and the journal from the watermark.
//!
//! The tests try to break the claims: a fresh node's state equals the state
//! the commands sent imply, calls in flight included; every journal record
//! below the watermark is covered by its agent's snapshot, and no snapshot
//! is ahead of the journal; the watermark stays within its bound with agents
//! that stopped early and after units that hold only snapshots; an erase
//! holds although its `Erased` record is below the watermark, and leaves no
//! readable state in any snapshot; snapshots of an encrypted type, their
//! blobs and the debug log lines hold no plaintext; a lost key quarantines
//! one agent; snapshot versions are refused or ignored as decided; policy
//! `None` writes nothing and switching it on catches up; a truncated
//! journal fails recovery.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Metadata};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use truso_blob::{BlobError, BlobRef, BlobStore, ObjectBlobStore};
use truso_core::{Agent, Ctx, Decision, Envelope, Input, Kind, LlmRequest, ToolOutcome};
use truso_crypt::Aad;
use truso_effects::{FakeLlm, HttpTool, Semantics};
use truso_runtime::{
    AgentOptions, BatchOptions, Node, NodeBuilder, RuntimeError, SnapshotPolicy, StoreKind,
};
use truso_storage::{
    DeadReason, DeadRecord, PartitionSnapshots, SnapshotRecord, Storage, partition_for,
};
use truso_testkit::{
    Backend, Behaviour, CommandClient, JournalChecker, StorageFixture, ToolServer, change_keys,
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
/// Text the tests put in agent state: it must not reach the snapshots of an
/// encrypted type.
const MARKER: &str = "MARKER-5d1c";
/// Text only the debug-log test puts in agent state: no captured log line
/// of the whole process may hold it.
const LOG_MARKER: &str = "LOGMARK-9b3e";
/// The policy of these tests unless a test says otherwise.
const POLICY: SnapshotPolicy = SnapshotPolicy {
    every: 5,
    max_lag: 40,
};
/// The most journal records one input of a [`Keeper`] appends: its input
/// record and at most one more (`handle` accepts one event, or makes one
/// call, or emits one output, or none of these). The bound test checks it
/// against the journal for its load.
const RECORDS_PER_INPUT: i64 = 2;
/// Name of the tool [`Keeper`] calls.
const LOOKUP: &str = "lookup";
/// Bytes of a text over the blob threshold (64 KiB).
const LARGE: usize = 200_000;

// ---- The agent -------------------------------------------------------------

/// An agent that keeps the text of each `Put` in order, and the answers of
/// its LLM and tool calls as a set (they arrive in no fixed order relative
/// to later commands); `Report` emits both.
struct Keeper;

#[derive(Serialize, Deserialize, Clone, Debug)]
enum Cmd {
    Put { text: String },
    Ask { text: String },
    Lookup { text: String },
    Report,
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct State {
    texts: Vec<String>,
    found: BTreeSet<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
enum Event {
    Put { text: String },
    Found { text: String },
}

/// What a [`Keeper`] holds.
#[derive(Serialize, Deserialize, Default, Clone, PartialEq)]
struct Report {
    texts: Vec<String>,
    found: BTreeSet<String>,
}

impl fmt::Debug for Report {
    /// Shows long texts by length only: a failing assertion on a report
    /// holding a large text stays readable.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let short = |t: &String| {
            if t.len() > 80 {
                format!("<{} bytes>", t.len())
            } else {
                t.clone()
            }
        };
        f.debug_struct("Report")
            .field("texts", &self.texts.iter().map(short).collect::<Vec<_>>())
            .field("found", &self.found)
            .finish()
    }
}

impl Agent for Keeper {
    const TYPE: &'static str = "keeper";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        let found = match input {
            Input::Command(Cmd::Put { text }) => {
                return Decision::Accept(vec![Event::Put { text }]);
            }
            Input::Command(Cmd::Ask { text }) => {
                ctx.call_llm(LlmRequest::prompt("fake", text, 64));
                return Decision::Accept(vec![]);
            }
            Input::Command(Cmd::Lookup { text }) => {
                ctx.call_tool(LOOKUP, &json!({ "q": text }));
                return Decision::Accept(vec![]);
            }
            Input::Command(Cmd::Report) => {
                ctx.emit(&Report {
                    texts: state.texts.clone(),
                    found: state.found.clone(),
                });
                return Decision::Accept(vec![]);
            }
            Input::LlmResult(result) => result.text(),
            // The tool server answers `{"echo": <arguments>, ...}`.
            Input::ToolResult(result) => match result.outcome {
                ToolOutcome::Ok(value) => value["echo"]["q"]
                    .as_str()
                    .map_or_else(|| format!("unexpected result {value}"), str::to_owned),
                ToolOutcome::Failed(reason)
                | ToolOutcome::Rejected(reason)
                | ToolOutcome::Unknown(reason) => format!("not ok: {reason}"),
            },
            _ => return Decision::Reject("unexpected input".into()),
        };
        Decision::Accept(vec![Event::Found { text: found }])
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Put { text } => state.texts.push(text.clone()),
            Event::Found { text } => {
                state.found.insert(text.clone());
            }
        }
    }
}

/// [`Keeper`] at schema version 2, under the same type name.
struct KeeperV2;

impl Agent for KeeperV2 {
    const TYPE: &'static str = Keeper::TYPE;
    const SCHEMA_VERSION: u32 = 2;
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        Keeper::handle(state, input, ctx)
    }

    fn apply(state: &mut State, event: &Event) {
        Keeper::apply(state, event);
    }
}

/// A text of `bytes` bytes (rounded up to whole markers) made of `marker`.
fn marker_text(marker: &str, bytes: usize) -> String {
    marker.repeat(bytes.div_ceil(marker.len()))
}

fn put(text: impl Into<String>) -> Cmd {
    Cmd::Put { text: text.into() }
}

fn holds(bytes: &[u8], marker: &str) -> bool {
    bytes.windows(marker.len()).any(|w| w == marker.as_bytes())
}

// ---- Blob store ------------------------------------------------------------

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

/// The bytes of a snapshot's payload: in the record, or fetched from `blobs`.
async fn payload_of(record: &SnapshotRecord, blobs: &Recording) -> Vec<u8> {
    let Some(blob) = &record.blob else {
        return record.payload.clone();
    };
    let blob = BlobRef {
        hash: blob.hash.as_slice().try_into().expect("a 32-byte hash"),
        size: blob.size,
        media_type: blob.media_type.clone(),
    };
    blobs.inner.get(&blob).await.expect("the snapshot's blob")
}

// ---- Log capture -----------------------------------------------------------

/// The log lines of the whole process at debug and above, captured by the
/// global subscriber's only layer: the lines that name an agent type, as
/// their fields (the message under `message`, the level under `level`),
/// and every event or span field set that holds [`LOG_MARKER`], rendered.
#[derive(Clone, Default)]
struct Log {
    lines: Arc<Mutex<Vec<HashMap<String, String>>>>,
    leaks: Arc<Mutex<Vec<String>>>,
}

impl Log {
    /// The process-wide instance, installed on first use.
    fn global() -> &'static Log {
        static GLOBAL: OnceLock<Log> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let log = Log::default();
            let subscriber = tracing_subscriber::registry().with(log.clone());
            tracing::subscriber::set_global_default(subscriber).expect("set global subscriber");
            log
        })
    }

    /// The lines of agent type `name` with message `message`, in order.
    fn lines(&self, name: &str, message: &str) -> Vec<HashMap<String, String>> {
        let lines = self.lines.lock().unwrap();
        lines
            .iter()
            .filter(|l| l.get("agent_type").map(String::as_str) == Some(name))
            .filter(|l| l["message"] == message)
            .cloned()
            .collect()
    }

    /// What node `node` logged on recovering partitions of agent type
    /// `name`, one entry per recovery, in order.
    fn recovered(&self, name: &str, node: &str) -> Vec<Recovery> {
        let number = |l: &HashMap<String, String>, field: &str| -> usize {
            l.get(field)
                .unwrap_or_else(|| panic!("no {field} in {l:?}"))
                .parse()
                .unwrap_or_else(|_| panic!("{field} is not a number in {l:?}"))
        };
        self.lines(name, "partition recovered")
            .into_iter()
            .filter(|l| l.get("node_id").map(String::as_str) == Some(node))
            .map(|l| Recovery {
                partition: number(&l, "partition") as i32,
                replayed: number(&l, "replayed"),
                from_snapshots: number(&l, "from_snapshots"),
                pending: number(&l, "pending"),
                keyless: number(&l, "keyless"),
            })
            .collect()
    }

    /// The captured field sets that hold [`LOG_MARKER`].
    fn leaks(&self) -> Vec<String> {
        self.leaks.lock().unwrap().clone()
    }

    fn check(&self, fields: &HashMap<String, String>) {
        if fields
            .iter()
            .any(|(k, v)| k.contains(LOG_MARKER) || v.contains(LOG_MARKER))
        {
            self.leaks.lock().unwrap().push(format!("{fields:?}"));
        }
    }
}

/// One "partition recovered" line.
#[derive(Debug)]
struct Recovery {
    partition: i32,
    replayed: usize,
    from_snapshots: usize,
    pending: usize,
    keyless: usize,
}

/// The fields of one log line or span, as text.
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
    fn enabled(&self, metadata: &Metadata<'_>, _ctx: Context<'_, S>) -> bool {
        *metadata.level() != Level::TRACE
    }

    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        fields
            .0
            .insert("level".to_owned(), event.metadata().level().to_string());
        self.check(&fields.0);
        if fields.0.contains_key("agent_type") && fields.0.contains_key("message") {
            self.lines.lock().unwrap().push(fields.0);
        }
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, _id: &Id, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        self.check(&fields.0);
    }

    fn on_record(&self, _id: &Id, values: &Record<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        values.record(&mut fields);
        self.check(&fields.0);
    }
}

// ---- Nodes -----------------------------------------------------------------

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// How a test node runs its agent type.
#[derive(Clone)]
struct Setup {
    policy: Option<SnapshotPolicy>,
    encrypted: bool,
    batch: BatchOptions,
    blobs: Option<Arc<dyn BlobStore>>,
}

impl Default for Setup {
    fn default() -> Self {
        Setup {
            policy: Some(POLICY),
            encrypted: false,
            batch: BatchOptions::default(),
            blobs: None,
        }
    }
}

impl Setup {
    fn encrypted() -> Setup {
        Setup {
            encrypted: true,
            ..Setup::default()
        }
    }

    fn with_blobs(mut self, blobs: &Arc<Recording>) -> Setup {
        let blobs: Arc<dyn BlobStore> = blobs.clone();
        self.blobs = Some(blobs);
        self
    }

    fn options(&self, name: &str) -> AgentOptions {
        AgentOptions::new(PARTITIONS)
            .name(name)
            .encrypted(self.encrypted)
            .batch(self.batch)
            .snapshots(self.policy)
    }
}

/// The id of node `label` of agent type `name`.
fn node_id(name: &str, label: &str) -> String {
    format!("{name}-{label}")
}

/// A node builder with its own storage instance, id [`node_id`], the memory
/// store and the blob store of `setup`; no agent type registered yet.
async fn builder(name: &str, label: &str, setup: &Setup) -> NodeBuilder {
    let mut builder = Node::builder()
        .storage(fixture().await.storage())
        .node_id(node_id(name, label))
        .store(StoreKind::Memory);
    if let Some(blobs) = &setup.blobs {
        builder = builder.blob_store(Arc::clone(blobs));
    }
    builder
}

fn spawn(builder: NodeBuilder) -> Running {
    let node = builder.build().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

/// Starts node `label` running [`Keeper`] as agent type `name`.
async fn start(name: &str, label: &str, setup: &Setup) -> Running {
    let builder = builder(name, label, setup).await;
    spawn(builder.register::<Keeper>(setup.options(name)))
}

/// Starts node `label` running [`KeeperV2`] as agent type `name`.
async fn start_v2(name: &str, label: &str, setup: &Setup) -> Running {
    let builder = builder(name, label, setup).await;
    spawn(builder.register::<KeeperV2>(setup.options(name)))
}

/// Starts node `label` running [`Keeper`] as agent type `name` with the
/// fake LLM and the tool [`LOOKUP`] of `server`, idempotent, whose calls
/// time out after `tool_timeout`.
async fn start_with_tools(
    name: &str,
    label: &str,
    server: &ToolServer,
    tool_timeout: Duration,
) -> Running {
    let setup = Setup::default();
    let tool = HttpTool::new(LOOKUP, server.url(LOOKUP), Semantics::Idempotent, json!({}))
        .unwrap()
        .timeout(tool_timeout);
    let builder = builder(name, label, &setup)
        .await
        .llm(Arc::new(FakeLlm::new()))
        .tool(Arc::new(tool));
    spawn(builder.register::<Keeper>(setup.options(name).tools([LOOKUP])))
}

async fn stop(node: Running) {
    node.stop.send(()).unwrap();
    timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

/// Waits for `node` to end on its own; returns how it ended.
async fn ended(node: Running) -> Result<(), RuntimeError> {
    let Running { stop, handle } = node;
    let result = timeout(T, handle).await.expect("node did not end").unwrap();
    // Held until here: dropping it would stop the node.
    drop(stop);
    result
}

// ---- Commands and reports --------------------------------------------------

/// Sets up a new agent type; returns a storage instance for readers, its
/// name and a driver.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, Driver) {
    Log::global();
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, Driver::new(client))
}

/// Sends commands and keeps what each [`Keeper`] holds once they are
/// processed.
struct Driver {
    client: CommandClient,
    expected: BTreeMap<String, Report>,
    /// Reports requested so far.
    outputs: usize,
}

impl Driver {
    fn new(client: CommandClient) -> Driver {
        Driver {
            client,
            expected: BTreeMap::new(),
            outputs: 0,
        }
    }

    /// Sends `plan`, each agent's commands in plan order and the agents
    /// concurrently.
    async fn send(&mut self, plan: &[(String, Cmd)]) {
        let mut by_agent: BTreeMap<&str, Vec<&Cmd>> = BTreeMap::new();
        for (agent, cmd) in plan {
            let expected = self.expected.entry(agent.clone()).or_default();
            match cmd {
                Cmd::Put { text } => expected.texts.push(text.clone()),
                Cmd::Ask { text } => {
                    expected.found.insert(format!("echo: {text}"));
                }
                Cmd::Lookup { text } => {
                    expected.found.insert(text.clone());
                }
                Cmd::Report => self.outputs += 1,
            }
            by_agent.entry(agent).or_default().push(cmd);
        }
        let client = &self.client;
        join_all(by_agent.into_iter().map(|(agent, cmds)| async move {
            for cmd in cmds {
                client.send_json(agent, cmd).await;
            }
        }))
        .await;
    }

    /// Sends `n` `Put`s to each of `agents`.
    async fn puts(&mut self, agents: &[String], n: usize) {
        let mut plan = Vec::new();
        for i in 0..n {
            for agent in agents {
                plan.push((agent.clone(), put(format!("{agent} {i}"))));
            }
        }
        self.send(&plan).await;
    }

    /// Sends a `Report` to each of `agents`, without waiting.
    async fn request_reports(&mut self, agents: &[String]) {
        let plan: Vec<(String, Cmd)> = agents.iter().map(|a| (a.clone(), Cmd::Report)).collect();
        self.send(&plan).await;
    }

    /// Waits for every report requested so far; returns the latest of each
    /// agent.
    async fn collect(&self) -> BTreeMap<String, Report> {
        let outs = self.client.outputs::<Report>(self.outputs, T).await;
        assert_eq!(outs.len(), self.outputs, "reports");
        let mut latest: BTreeMap<String, (u64, Report)> = BTreeMap::new();
        for (agent, seq, report) in outs {
            if latest.get(&agent).is_none_or(|(s, _)| *s < seq) {
                latest.insert(agent, (seq, report));
            }
        }
        latest.into_iter().map(|(a, (_, r))| (a, r)).collect()
    }

    /// Sends a `Report` to each of `agents` and waits for it; returns the
    /// latest report of each agent reported so far.
    async fn report(&mut self, agents: &[String]) -> BTreeMap<String, Report> {
        self.request_reports(agents).await;
        self.collect().await
    }

    /// Asserts that each of `agents` reports what the commands sent to it
    /// imply.
    async fn assert_reports(&mut self, agents: &[String]) {
        let got = self.report(agents).await;
        for agent in agents {
            assert_eq!(
                got.get(agent),
                Some(&self.expected[agent]),
                "report of {agent}"
            );
        }
    }

    /// Reports `agents` until each reports what the commands sent imply,
    /// within [`T`]; for answers of calls that arrive after the reports.
    async fn reports_reach_expected(&mut self, agents: &[String]) {
        let deadline = Instant::now() + T;
        loop {
            let got = self.report(agents).await;
            let done = agents.iter().all(|a| got.get(a) == Some(&self.expected[a]));
            if done {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "reports did not reach the expected state: {got:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// `n` agent ids `{prefix}-{i}`, of partition `partition` if given.
fn agents(prefix: &str, partition: Option<i32>, n: usize) -> Vec<String> {
    (0..)
        .map(|i| format!("{prefix}-{i}"))
        .filter(|id| partition.is_none_or(|p| partition_for(id, PARTITIONS) == p))
        .take(n)
        .collect()
}

/// An agent id other than `agent` of `agent`'s partition.
fn neighbour_of(agent: &str) -> String {
    agents("n", Some(partition_for(agent, PARTITIONS)), 1).remove(0)
}

/// `n` agent ids `{prefix}-{i}` of each partition.
fn agents_per_partition(prefix: &str, n: usize) -> Vec<String> {
    (0..PARTITIONS)
        .flat_map(|p| agents(prefix, Some(p), n))
        .collect()
}

/// Runs the journal of partition `partition` (each partition if `None`)
/// past `max_lag` many times over: `puts` `Put`s to each of 10 new agents
/// `{prefix}-*` of the partition, then waits for their reports. Returns the
/// agents.
async fn churn(d: &mut Driver, prefix: &str, partition: Option<i32>, puts: usize) -> Vec<String> {
    let busy = match partition {
        Some(p) => agents(prefix, Some(p), 10),
        None => agents_per_partition(prefix, 10),
    };
    d.puts(&busy, puts).await;
    d.report(&busy).await;
    busy
}

// ---- Storage readers -------------------------------------------------------

/// Every journal record of partition `p` of `name`, with its offset.
async fn partition_journal(storage: &Arc<dyn Storage>, name: &str, p: i32) -> Vec<(i64, Envelope)> {
    timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap()
}

/// Every journal record of `name`, of every partition.
async fn journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        all.extend(
            partition_journal(storage, name, p)
                .await
                .into_iter()
                .map(|(_, e)| e),
        );
    }
    all
}

/// The records of `agent` among `records`, in seq order.
fn records_of(records: &[Envelope], agent: &str) -> Vec<Envelope> {
    let mut of: Vec<Envelope> = records
        .iter()
        .filter(|e| e.agent_id == agent)
        .cloned()
        .collect();
    of.sort_by_key(|e| e.seq);
    of
}

/// The offset after the last of `records`; 0 if there is none.
fn end_of(records: &[(i64, Envelope)]) -> i64 {
    records.last().map_or(0, |(offset, _)| offset + 1)
}

/// The committed snapshots and watermark of partition `p` of `name`.
async fn load(storage: &Arc<dyn Storage>, name: &str, p: i32) -> PartitionSnapshots {
    timeout(T, storage.snapshots().load(name, p))
        .await
        .expect("the snapshot load did not end")
        .unwrap()
}

/// The snapshot of `agent` in `snaps`, if any.
fn snapshot<'a>(snaps: &'a PartitionSnapshots, agent: &str) -> Option<&'a SnapshotRecord> {
    snaps
        .snapshots
        .iter()
        .find(|(a, _)| a == agent)
        .map(|(_, r)| r)
}

/// Asserts what the snapshots of partition `p` claim against its journal
/// `records`: no snapshot is ahead of its agent's journal (its `next_seq` is
/// at most the agent's next seq), and every record below the watermark is
/// covered by its agent's snapshot (its seq is below the snapshot's
/// `next_seq`). Returns the watermark.
fn assert_covered(p: i32, records: &[(i64, Envelope)], snaps: &PartitionSnapshots) -> Option<i64> {
    let mut next: HashMap<&str, u64> = HashMap::new();
    for (_, env) in records {
        let n = next.entry(env.agent_id.as_str()).or_default();
        *n = (*n).max(env.seq + 1);
    }
    for (agent, record) in &snaps.snapshots {
        let journal_next = next.get(agent.as_str()).copied().unwrap_or(0);
        assert!(
            record.next_seq <= journal_next,
            "partition {p}: the snapshot of {agent} at seq {} is ahead of its journal at {journal_next}",
            record.next_seq
        );
    }
    let w = snaps.watermark?;
    let covers: HashMap<&str, u64> = snaps
        .snapshots
        .iter()
        .map(|(a, r)| (a.as_str(), r.next_seq))
        .collect();
    for (offset, env) in records.iter().filter(|(offset, _)| *offset < w) {
        let covered = covers
            .get(env.agent_id.as_str())
            .is_some_and(|next_seq| env.seq < *next_seq);
        assert!(
            covered,
            "partition {p}: record {offset} (agent {}, seq {}) is below the watermark {w} \
             and no snapshot covers it",
            env.agent_id, env.seq
        );
    }
    Some(w)
}

/// The bound on journal end − watermark for `policy` and batches of at most
/// `max_commands` commands: `max_lag + max_lag / 4` plus one batch of
/// journal records (plan ruling 10).
///
/// The journal end is the offset after the last record, not a backend's
/// end offset: on Kafka that holds the last transaction's commit marker,
/// which no recovery reads. Why no slack for markers: before a batch the
/// forced pass leaves no agent dirty below `head - max_lag` (`head` being
/// the offset after the last record the runner committed); the unit then
/// writes the watermark unless it moved less than `max_lag / 4` (at least
/// 1), so the stored watermark is at least `head - max_lag - max_lag / 4 +
/// 1`, or exactly the candidate, at least `head - max_lag`. The batch's
/// records follow `head` after at most one commit marker on Kafka, so the
/// journal end is at most `head + 1 + records`. Both cases give at most
/// `max_lag + max_lag / 4 + records` (`max_lag / 4` is at least 1). Extra
/// units of the forced pass append no journal record and move no `head`.
fn bound(policy: SnapshotPolicy, max_commands: usize) -> i64 {
    let max_lag = i64::try_from(policy.max_lag).unwrap();
    let step = (max_lag / 4).max(1);
    max_lag + step + i64::try_from(max_commands).unwrap() * RECORDS_PER_INPUT
}

/// For each partition of `name`: its journal and snapshots, with the
/// coverage asserted ([`assert_covered`]), a watermark present and the
/// journal end at most `bound` above it.
async fn assert_within_bound(
    storage: &Arc<dyn Storage>,
    name: &str,
    bound: i64,
) -> Vec<(Vec<(i64, Envelope)>, PartitionSnapshots)> {
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        let records = partition_journal(storage, name, p).await;
        let snaps = load(storage, name, p).await;
        let w = assert_covered(p, &records, &snaps)
            .unwrap_or_else(|| panic!("partition {p} has no watermark"));
        let end = end_of(&records);
        assert!(
            end - w <= bound,
            "partition {p}: journal end {end} − watermark {w} = {} is over the bound {bound}",
            end - w
        );
        all.push((records, snaps));
    }
    all
}

/// Asserts that the journal checker finds the history of `name` clean.
async fn assert_checked(storage: &Arc<dyn Storage>, name: &str, blobs: Option<&dyn BlobStore>) {
    let storage = storage.as_ref();
    let report = match blobs {
        Some(blobs) => {
            let check = JournalChecker::check_with_blobs(storage, name, PARTITIONS, blobs);
            timeout(T, check).await
        }
        None => timeout(T, JournalChecker::check(storage, name, PARTITIONS)).await,
    };
    let found = report.expect("the check did not end").unwrap().violations;
    assert!(found.is_empty(), "journal invariant violations: {found:#?}");
}

/// Waits until the journal of partition `p` holds the `Erased` record of
/// `agent`; returns its offset.
async fn erased_offset(storage: &Arc<dyn Storage>, name: &str, agent: &str) -> i64 {
    let p = partition_for(agent, PARTITIONS);
    timeout(T, async {
        loop {
            let records = partition_journal(storage, name, p).await;
            if let Some((offset, _)) = records
                .iter()
                .find(|(_, e)| e.agent_id == agent && e.kind() == Kind::Erased)
            {
                return *offset;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("no Erased record")
}

/// Waits until the dead letters of `name` hold `n` records of `reason`;
/// returns those.
async fn dead_of(
    storage: &Arc<dyn Storage>,
    name: &str,
    reason: DeadReason,
    n: usize,
) -> Vec<DeadRecord> {
    timeout(T, async {
        loop {
            let dead: Vec<DeadRecord> = storage
                .reader()
                .read_dead(name)
                .await
                .unwrap()
                .into_iter()
                .filter(|d| d.reason == reason)
                .collect();
            if dead.len() >= n {
                return dead;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("fewer than {n} dead letters of reason {reason:?}"))
}

// ---- Tests -----------------------------------------------------------------

#[tokio::test]
async fn fresh_node_recovers_from_snapshots_with_the_state_of_full_replay() {
    let (storage, name, mut d) = setup("snap-equiv").await;
    let server = ToolServer::start().await;
    // Calls are executed, never answered: in flight at the stop.
    server.respond(LOOKUP, Behaviour::Hang);
    let a = start_with_tools(&name, "a", &server, Duration::from_secs(600)).await;
    let all = agents("agent", None, 20);
    let mut plan = Vec::new();
    for i in 0..30 {
        for agent in &all {
            let text = format!("{agent} {i} {MARKER}");
            let cmd = match i % 10 {
                3 => Cmd::Lookup { text },
                7 => Cmd::Ask { text },
                _ => Cmd::Put { text },
            };
            plan.push((agent.clone(), cmd));
        }
    }
    d.send(&plan).await;
    d.report(&all).await;
    let lookups = all.len() * 3;
    timeout(T, async {
        while server.invocations().len() < lookups {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the lookups did not reach the tool server");
    stop(a).await;

    let mut tails = HashMap::new();
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        let w = assert_covered(p, &records, &snaps).expect("a watermark");
        tails.insert(p, end_of(&records) - w);
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for (_, env) in &records {
            *counts.entry(env.agent_id.as_str()).or_default() += 1;
        }
        for (agent, n) in counts.into_iter().filter(|(_, n)| *n >= 5) {
            assert!(
                snapshot(&snaps, agent).is_some(),
                "no snapshot of {agent} ({n} records)"
            );
        }
    }

    // Another node, without a store: snapshots and the tail; the calls in
    // flight are made again and answered now.
    server.respond(LOOKUP, Behaviour::Ok);
    let b = start_with_tools(&name, "b", &server, Duration::from_secs(30)).await;
    d.reports_reach_expected(&all).await;
    stop(b).await;

    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    assert_eq!(recovered.len(), PARTITIONS as usize, "{recovered:?}");
    for r in &recovered {
        assert!(r.from_snapshots > 0, "{r:?}");
        assert!(
            i64::try_from(r.replayed).unwrap() <= tails[&r.partition],
            "{r:?} read past the tail {}",
            tails[&r.partition]
        );
    }
    let pending: usize = recovered.iter().map(|r| r.pending).sum();
    assert!(pending >= lookups, "{recovered:?}");
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn watermark_stays_within_the_bound_with_agents_that_stopped_early() {
    let (storage, name, mut d) = setup("snap-bound").await;
    let node = start(&name, "a", &Setup::default()).await;
    // Two commands each, four records: below `every`, never touched again.
    let early = agents("early", None, 3);
    d.puts(&early, 2).await;
    let busy = agents_per_partition("busy", 10);
    d.puts(&busy, 45).await;
    d.report(&busy).await;
    stop(node).await;

    let bound = bound(POLICY, BatchOptions::default().max_commands);
    let parts = assert_within_bound(&storage, &name, bound).await;
    let max_lag = i64::try_from(POLICY.max_lag).unwrap();
    for (p, (records, snaps)) in (0..PARTITIONS).zip(&parts) {
        assert!(
            i64::try_from(records.len()).unwrap() >= 20 * max_lag,
            "partition {p}: {} records",
            records.len()
        );
        // Each command journaled exactly RECORDS_PER_INPUT records.
        let commands: usize = early
            .iter()
            .chain(&busy)
            .filter(|a| partition_for(a, PARTITIONS) == p)
            .map(|a| if early.contains(a) { 2 } else { 46 })
            .sum();
        assert_eq!(
            i64::try_from(records.len()).unwrap(),
            i64::try_from(commands).unwrap() * RECORDS_PER_INPUT,
            "partition {p}"
        );
        for agent in early.iter().filter(|a| partition_for(a, PARTITIONS) == p) {
            let record = snapshot(snaps, agent).unwrap_or_else(|| panic!("no snapshot of {agent}"));
            // Seqs start at 1: the snapshot covers seqs 1 to 4.
            assert_eq!(record.next_seq, 5, "{agent}");
        }
    }

    // A node without a store folds at most the bound.
    let node = start(&name, "b", &Setup::default()).await;
    let reported: Vec<String> = early.iter().chain(&busy).cloned().collect();
    d.assert_reports(&reported).await;
    stop(node).await;
    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    assert_eq!(recovered.len(), PARTITIONS as usize, "{recovered:?}");
    for r in &recovered {
        assert!(r.from_snapshots > 0, "{r:?}");
        assert!(i64::try_from(r.replayed).unwrap() <= bound, "{r:?}");
    }
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn erased_agent_stays_erased_for_a_fresh_node_with_its_erased_record_below_the_watermark() {
    let (storage, name, mut d) = setup("snap-erased").await;
    let setup = Setup::encrypted();
    let node = start(&name, "a", &setup).await;
    let p = partition_for("a", PARTITIONS);
    let neighbour = neighbour_of("a");
    d.client.send_json("a", &put(format!("a {MARKER}"))).await;
    d.puts(std::slice::from_ref(&neighbour), 3).await;
    d.report(std::slice::from_ref(&neighbour)).await;
    d.client.erase("a").await.unwrap();
    let erased_at = erased_offset(&storage, &name, "a").await;
    // The watermark of a's partition runs past the Erased record.
    let busy = churn(&mut d, "busy", Some(p), 20).await;
    stop(node).await;

    let records = partition_journal(&storage, &name, p).await;
    let snaps = load(&storage, &name, p).await;
    let w = assert_covered(p, &records, &snaps).expect("a watermark");
    assert!(w > erased_at, "watermark {w}, Erased record at {erased_at}");
    let marker = snapshot(&snaps, "a").expect("the erased marker");
    let of_a = records_of(&journal(&storage, &name).await, "a");
    // Seqs start at 1: the marker covers every record of a.
    assert_eq!(
        *marker,
        SnapshotRecord::erased_marker(of_a.len() as u64 + 1, 1)
    );

    let node = start(&name, "b", &setup).await;
    d.client
        .send_json("a", &put(format!("again {MARKER}")))
        .await;
    let mut reported = busy;
    reported.push(neighbour);
    d.assert_reports(&reported).await;
    let dead = dead_of(&storage, &name, DeadReason::Erased, 1).await;
    stop(node).await;
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].key.as_deref(), Some(&b"a"[..]));
    assert!(dead[0].payload.is_empty());
    assert_eq!(records_of(&journal(&storage, &name).await, "a"), of_a);
    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    let of_p: Vec<&Recovery> = recovered.iter().filter(|r| r.partition == p).collect();
    assert!(
        of_p.len() == 1 && of_p[0].from_snapshots > 0,
        "{recovered:?}"
    );
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn after_erase_no_snapshot_reader_yields_the_state() {
    let f = fixture().await;
    let (storage, name, mut d) = setup("snap-erase-readers").await;
    let blobs = Arc::new(Recording::new());
    let setup = Setup::encrypted().with_blobs(&blobs);
    let p = partition_for("a", PARTITIONS);
    let neighbour = neighbour_of("a");
    let both = ["a".to_owned(), neighbour.clone()];
    let mut read: Vec<(String, SnapshotRecord)> = Vec::new();

    // Two nodes in turn give a two snapshots: one inline, one in a blob.
    let node = start(&name, "a", &setup).await;
    for n in 0..3 {
        d.send(&[
            ("a".to_owned(), put(format!("a{n} {MARKER}"))),
            (neighbour.clone(), put(format!("n{n} {MARKER}"))),
        ])
        .await;
    }
    d.report(&both).await;
    stop(node).await;
    read.extend(load(&storage, &name, p).await.snapshots);
    let node = start(&name, "b", &setup).await;
    d.send(&[("a".to_owned(), put(marker_text(MARKER, LARGE)))])
        .await;
    d.send(&[("a".to_owned(), put(format!("a3 {MARKER}")))])
        .await;
    d.send(&[(neighbour.clone(), put(format!("n3 {MARKER}")))])
        .await;
    d.report(&both).await;
    stop(node).await;
    read.extend(load(&storage, &name, p).await.snapshots);

    let node = start(&name, "c", &setup).await;
    d.client.erase("a").await.unwrap();
    erased_offset(&storage, &name, "a").await;
    d.send(&[(neighbour.clone(), put(format!("n4 {MARKER}")))])
        .await;
    d.assert_reports(std::slice::from_ref(&neighbour)).await;
    stop(node).await;
    let now = load(&storage, &name, p).await;
    read.extend(now.snapshots.iter().cloned());

    // The agent's record is the erased marker.
    let marker = snapshot(&now, "a").expect("a snapshot of a");
    assert!(marker.erased, "{marker:?}");
    assert!(
        marker.payload.is_empty() && marker.blob.is_none(),
        "{marker:?}"
    );
    assert!(
        marker.key_id.is_none() && marker.encryption.is_none(),
        "{marker:?}"
    );

    // Every sealed record ever read: no remaining key opens one of a, and
    // one that opens is another agent's, with its own key.
    let mut keys = Vec::new();
    for q in 0..PARTITIONS {
        keys.extend(storage.keys().load(&name, q).await.unwrap());
    }
    assert!(
        keys.iter().all(|(agent, _)| agent != "a"),
        "the key of a is still stored"
    );
    let (mut sealed_of_a, mut opened) = (0, 0);
    for (agent, record) in &read {
        let Some(seal) = &record.encryption else {
            assert!(
                record.erased || agent != "a",
                "unsealed snapshot of a: {record:?}"
            );
            continue;
        };
        if agent == "a" {
            sealed_of_a += 1;
        }
        let ciphertext = payload_of(record, &blobs).await;
        let aad = Aad::Snapshot {
            agent_id: agent,
            next_seq: record.next_seq,
        };
        for (holder, key) in &keys {
            if truso_crypt::open(key, &aad, &seal.nonce, &ciphertext).is_ok() {
                assert_ne!(agent, "a", "a snapshot of a opens with the key of {holder}");
                assert_eq!(record.key_id.as_deref(), Some(key.id()));
                opened += 1;
            }
        }
    }
    assert!(sealed_of_a >= 2, "{read:?}");
    assert!(
        read.iter().any(|(a, r)| a == "a" && r.blob.is_some()),
        "no snapshot of a in a blob: {read:?}"
    );
    assert!(
        opened > 0,
        "no snapshot opened at all: the check is vacuous"
    );

    // Raw bytes: no record and no blob holds the marker text.
    for (agent, record) in &read {
        assert!(
            !holds(&record.encode(), MARKER),
            "plaintext snapshot of {agent}"
        );
    }
    for (bytes, _) in blobs.puts.lock().unwrap().iter() {
        assert!(!holds(bytes, MARKER), "plaintext blob");
    }
    if !skip_unless(f, Backend::Postgres, "only PostgreSQL's table is read raw") {
        let hex = f.postgres().unwrap().psql(
            "SELECT encode(record, 'hex') FROM truso.snapshots WHERE agent_type = :'t'",
            &[("t", &name)],
        );
        let marker_hex: String = MARKER.bytes().map(|b| format!("{b:02x}")).collect();
        assert!(hex.lines().count() >= 2, "{hex}");
        assert!(
            !hex.contains(&marker_hex),
            "plaintext in the snapshots table"
        );
    }
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}

/// Sends the state of the plaintext tests: `small` gets six texts holding
/// [`MARKER`], `big` one text over the blob threshold and four small ones;
/// then runs both partitions past `max_lag`. Returns the agents reported.
async fn marker_state(d: &mut Driver) -> Vec<String> {
    let (small, big) = ("small".to_owned(), "big".to_owned());
    d.send(&[(big.clone(), put(marker_text(MARKER, LARGE)))])
        .await;
    for n in 0..6 {
        d.send(&[(small.clone(), put(format!("s{n} {MARKER}")))])
            .await;
    }
    for n in 0..4 {
        d.send(&[(big.clone(), put(format!("b{n} {MARKER}")))])
            .await;
    }
    let mut reported = vec![small, big];
    d.report(&reported).await;
    reported.extend(churn(d, "busy", None, 20).await);
    reported
}

#[tokio::test]
async fn snapshots_and_blobs_of_an_encrypted_type_hold_no_plaintext() {
    let (storage, name, mut d) = setup("snap-enc").await;
    let blobs = Arc::new(Recording::new());
    let setup = Setup::encrypted().with_blobs(&blobs);
    let node = start(&name, "a", &setup).await;
    let reported = marker_state(&mut d).await;
    stop(node).await;

    let mut in_blob = 0;
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        assert_covered(p, &records, &snaps).expect("a watermark");
        assert!(!snaps.snapshots.is_empty(), "partition {p}");
        for (agent, record) in &snaps.snapshots {
            assert!(!record.erased, "{agent}: {record:?}");
            assert!(
                record.key_id.is_some() && record.encryption.is_some(),
                "unsealed snapshot of {agent}: {record:?}"
            );
            assert!(
                !holds(&record.encode(), MARKER),
                "plaintext snapshot of {agent}"
            );
            in_blob += usize::from(record.blob.is_some());
        }
    }
    assert!(
        snapshot(
            &load(&storage, &name, partition_for("big", PARTITIONS)).await,
            "big"
        )
        .is_some_and(|r| r.blob.is_some())
    );
    assert!(in_blob > 0);
    {
        let puts = blobs.puts.lock().unwrap();
        assert!(!puts.is_empty());
        for (bytes, media_type) in puts.iter() {
            assert!(!holds(bytes, MARKER), "plaintext blob");
            assert_eq!(media_type, "application/octet-stream");
        }
    }

    // A fresh node opens them, the one in the blob store included.
    let node = start(&name, "b", &setup).await;
    d.assert_reports(&reported).await;
    stop(node).await;
    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    assert!(
        recovered.iter().all(|r| r.from_snapshots > 0),
        "{recovered:?}"
    );
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}

#[tokio::test]
async fn unencrypted_type_without_keys_writes_plain_snapshots() {
    let (storage, name, mut d) = setup("snap-plain").await;
    let blobs = Arc::new(Recording::new());
    let setup = Setup::default().with_blobs(&blobs);
    let node = start(&name, "a", &setup).await;
    let reported = marker_state(&mut d).await;
    stop(node).await;

    for p in 0..PARTITIONS {
        assert!(storage.keys().load(&name, p).await.unwrap().is_empty());
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        assert_covered(p, &records, &snaps).expect("a watermark");
        for (agent, record) in &snaps.snapshots {
            assert!(
                record.key_id.is_none() && record.encryption.is_none(),
                "sealed snapshot of {agent}: {record:?}"
            );
        }
    }
    let small = load(&storage, &name, partition_for("small", PARTITIONS)).await;
    let small = snapshot(&small, "small").expect("a snapshot of small");
    assert!(
        small.blob.is_none() && holds(&small.payload, MARKER),
        "{small:?}"
    );
    let big = load(&storage, &name, partition_for("big", PARTITIONS)).await;
    let big = snapshot(&big, "big").expect("a snapshot of big");
    assert!(
        big.blob
            .as_ref()
            .is_some_and(|b| b.media_type == "application/json"),
        "{big:?}"
    );
    assert!(holds(&payload_of(big, &blobs).await, MARKER));

    let node = start(&name, "b", &setup).await;
    d.assert_reports(&reported).await;
    stop(node).await;
    assert_checked(&storage, &name, Some(blobs.as_ref())).await;
}

#[tokio::test]
async fn lost_key_quarantines_one_agent_and_restoring_it_recovers_full_state() {
    let (storage, name, mut d) = setup("snap-lost-key").await;
    let setup = Setup::encrypted();
    let p = partition_for("a", PARTITIONS);
    let neighbour = neighbour_of("a");
    let both = ["a".to_owned(), neighbour.clone()];
    let node = start(&name, "a", &setup).await;
    for n in 0..3 {
        d.send(&[
            ("a".to_owned(), put(format!("a{n} {MARKER}"))),
            (neighbour.clone(), put(format!("n{n} {MARKER}"))),
        ])
        .await;
    }
    d.report(&both).await;
    let busy = churn(&mut d, "busy", Some(p), 20).await;
    stop(node).await;

    // a's state is in its sealed snapshot, all its records below the watermark.
    let records = partition_journal(&storage, &name, p).await;
    let snaps = load(&storage, &name, p).await;
    let w = assert_covered(p, &records, &snaps).expect("a watermark");
    let last_of_a = records
        .iter()
        .filter(|(_, e)| e.agent_id == "a")
        .map(|(o, _)| *o)
        .max()
        .unwrap();
    assert!(
        w > last_of_a,
        "watermark {w}, last record of a at {last_of_a}"
    );
    let sealed = snapshot(&snaps, "a").expect("a snapshot of a");
    assert!(sealed.encryption.is_some(), "{sealed:?}");

    let key = storage.keys().load(&name, p).await.unwrap()["a"].clone();
    change_keys(storage.as_ref(), &name, PARTITIONS, p, |w| {
        w.delete_key("a")
    })
    .await;

    // Without the key: a's commands are dead-lettered, its neighbours run.
    let node = start(&name, "b", &setup).await;
    d.client.send_json("a", &put("lost")).await;
    let mut neighbours = busy;
    neighbours.push(neighbour.clone());
    d.assert_reports(&neighbours).await;
    let dead = dead_of(&storage, &name, DeadReason::KeyMissing, 1).await;
    stop(node).await;
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].key.as_deref(), Some(&b"a"[..]));
    assert!(dead[0].payload.is_empty());
    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    let of_p: Vec<&Recovery> = recovered.iter().filter(|r| r.partition == p).collect();
    assert!(of_p.len() == 1 && of_p[0].keyless == 1, "{recovered:?}");
    assert!(
        !storage
            .keys()
            .load(&name, p)
            .await
            .unwrap()
            .contains_key("a")
    );

    // The key restored: a fresh node runs a with its full state.
    change_keys(storage.as_ref(), &name, PARTITIONS, p, |w| {
        w.put_key("a", &key)
    })
    .await;
    let node = start(&name, "c", &setup).await;
    d.assert_reports(&both).await;
    d.send(&[("a".to_owned(), put("after"))]).await;
    d.assert_reports(&both).await;
    stop(node).await;
    assert_eq!(d.expected["a"].texts.len(), 4);
    assert_eq!(
        storage.keys().load(&name, p).await.unwrap()["a"].id(),
        key.id()
    );
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn node_with_a_newer_snapshot_than_its_schema_refuses_the_partition() {
    let (storage, name, mut d) = setup("snap-newer").await;
    let node = start_v2(&name, "a", &Setup::default()).await;
    // Six records each: every agent of both partitions has a snapshot.
    let all = agents_per_partition("agent", 3);
    d.puts(&all, 3).await;
    d.report(&all).await;
    stop(node).await;
    for p in 0..PARTITIONS {
        let snaps = load(&storage, &name, p).await;
        assert!(!snaps.snapshots.is_empty(), "partition {p}");
        assert!(snaps.snapshots.iter().all(|(_, r)| r.schema_version == 2));
    }

    let node = start(&name, "b", &Setup::default()).await;
    let err = ended(node)
        .await
        .expect_err("the node opened a partition with newer snapshots");
    match &err {
        RuntimeError::SnapshotVersion {
            agent_type,
            found_schema,
            node_schema,
            ..
        } => {
            assert_eq!(agent_type, &name);
            assert_eq!((*found_schema, *node_schema), (2, 1));
        }
        other => panic!("unexpected error: {other}"),
    }
    let text = err.to_string();
    assert!(
        text.contains("schema version 2") && text.contains("schema version 1"),
        "{text}"
    );
}

#[tokio::test]
async fn node_with_a_newer_schema_replays_in_full_then_rewrites_snapshots() {
    let (storage, name, mut d) = setup("snap-older").await;
    let node = start(&name, "a", &Setup::default()).await;
    let mut all = agents_per_partition("agent", 3);
    d.puts(&all, 3).await;
    d.report(&all).await;
    all.extend(churn(&mut d, "busy", None, 20).await);
    stop(node).await;
    let mut ends = Vec::new();
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        assert_covered(p, &records, &snaps).expect("a watermark");
        assert!(snaps.snapshots.iter().all(|(_, r)| r.schema_version == 1));
        ends.push(end_of(&records));
    }

    let node = start_v2(&name, "b", &Setup::default()).await;
    d.assert_reports(&all).await;
    stop(node).await;
    let ignored = Log::global().lines(&name, "snapshots ignored; the whole journal was replayed");
    let ignored: Vec<_> = ignored
        .iter()
        .filter(|l| l["node_id"] == node_id(&name, "b"))
        .collect();
    assert_eq!(ignored.len(), PARTITIONS as usize, "{ignored:?}");
    assert!(ignored.iter().all(|l| l["level"] == "WARN"), "{ignored:?}");

    // The forced pass before the first batch rewrote every agent whose
    // oldest record is below the end then minus max_lag (after a full
    // replay an agent is dirty from its first record).
    let max_lag = i64::try_from(POLICY.max_lag).unwrap();
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        assert_covered(p, &records, &snaps).expect("a watermark");
        let forced = ends[p as usize] - max_lag;
        let mut rewritten = 0;
        for (agent, record) in &snaps.snapshots {
            let first = records
                .iter()
                .find(|(_, e)| &e.agent_id == agent)
                .map(|(o, _)| *o)
                .unwrap();
            if first < forced {
                assert_eq!(record.schema_version, 2, "{agent}, first record at {first}");
            }
            rewritten += usize::from(record.schema_version == 2);
        }
        assert!(rewritten > 0, "partition {p}");
    }
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn policy_none_writes_nothing_and_switching_it_on_catches_up() {
    let (storage, name, mut d) = setup("snap-none").await;
    let off = Setup {
        policy: None,
        ..Setup::default()
    };
    let node = start(&name, "a", &off).await;
    let busy = churn(&mut d, "busy", None, 45).await;
    stop(node).await;
    let max_lag = usize::try_from(POLICY.max_lag).unwrap();
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        assert!(
            records.len() >= 20 * max_lag,
            "partition {p}: {}",
            records.len()
        );
        let snaps = load(&storage, &name, p).await;
        assert_eq!(snaps.watermark, None, "partition {p}");
        assert!(snaps.snapshots.is_empty(), "partition {p}: {snaps:?}");
    }

    // Switched on: one batch per partition later every agent is within the bound.
    let node = start(&name, "b", &Setup::default()).await;
    let probes: Vec<String> = (0..PARTITIONS)
        .map(|p| agents("busy", Some(p), 1).remove(0))
        .collect();
    d.assert_reports(&probes).await;
    stop(node).await;
    let bound = bound(POLICY, BatchOptions::default().max_commands);
    assert_within_bound(&storage, &name, bound).await;

    let node = start(&name, "c", &Setup::default()).await;
    d.assert_reports(&busy).await;
    stop(node).await;
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn no_snapshot_content_in_debug_logs_of_an_encrypted_type() {
    let (storage, name, mut d) = setup("snap-logs").await;
    let blobs = Arc::new(Recording::new());
    let setup = Setup::encrypted().with_blobs(&blobs);
    let node = start(&name, "a", &setup).await;
    let (small, big, gone) = ("small".to_owned(), "big".to_owned(), "gone".to_owned());
    d.send(&[(big.clone(), put(marker_text(LOG_MARKER, LARGE)))])
        .await;
    for n in 0..6 {
        d.send(&[
            (small.clone(), put(format!("s{n} {LOG_MARKER}"))),
            (gone.clone(), put(format!("g{n} {LOG_MARKER}"))),
        ])
        .await;
    }
    let mut reported = vec![small, big];
    d.report(&reported).await;
    d.client.erase(&gone).await.unwrap();
    erased_offset(&storage, &name, &gone).await;
    reported.extend(churn(&mut d, "busy", None, 20).await);
    stop(node).await;
    let node = start(&name, "b", &setup).await;
    d.assert_reports(&reported).await;
    stop(node).await;

    let log = Log::global();
    // Debug lines were captured: the units with snapshots, and the
    // recoveries from them.
    let units = log.lines(&name, "transaction committed");
    assert!(
        units
            .iter()
            .any(|l| l["level"] == "DEBUG" && l.get("snapshots").is_some_and(|s| s != "0")),
        "no debug line of a unit with snapshots"
    );
    let recovered = log.recovered(&name, &node_id(&name, "b"));
    assert!(
        recovered.iter().all(|r| r.from_snapshots > 0),
        "{recovered:?}"
    );
    let leaks = log.leaks();
    assert!(leaks.is_empty(), "log lines hold the marker: {leaks:?}");
}

/// Runs a node of a new agent type past `max_lag` and stops it; returns
/// the storage, the name, and a partition that holds journal records at or
/// above its watermark, with the watermark and those records' offsets.
async fn truncation_setup(prefix: &str) -> (Arc<dyn Storage>, String, i32, i64, Vec<i64>) {
    let (storage, name, mut d) = setup(prefix).await;
    let node = start(&name, "a", &Setup::default()).await;
    churn(&mut d, "busy", None, 20).await;
    stop(node).await;
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        let w = assert_covered(p, &records, &snaps).expect("a watermark");
        let tail: Vec<i64> = records
            .iter()
            .map(|(offset, _)| *offset)
            .filter(|offset| *offset >= w)
            .collect();
        if !tail.is_empty() {
            return (storage, name, p, w, tail);
        }
    }
    panic!("no partition has a record at or above its watermark");
}

/// Deletes the journal rows of partition `p` of `name` with offsets up to
/// and including `last`, by SQL: as an operator truncating the journal.
fn delete_journal_through(f: &StorageFixture, name: &str, p: i32, last: i64) {
    f.postgres().unwrap().psql(
        r#"DELETE FROM truso.journal
           WHERE agent_type = :'t' AND partition = :'p' AND "offset" <= :'o'"#,
        &[("t", name), ("p", &p.to_string()), ("o", &last.to_string())],
    );
}

/// Starts a node of `name` and asserts that its run ends with
/// [`RuntimeError::Truncated`] for partition `p`, naming `needed` and
/// `start`.
async fn assert_truncated(name: &str, p: i32, needed: i64, start_at: i64) {
    let node = start(name, "b", &Setup::default()).await;
    let err = ended(node)
        .await
        .expect_err("the node opened a truncated partition");
    match &err {
        RuntimeError::Truncated {
            agent_type,
            partition,
            needed: n,
            start: s,
        } => assert_eq!(
            (agent_type.as_str(), *partition, *n, *s),
            (name, p, needed, start_at),
            "{err}"
        ),
        other => panic!("unexpected error: {other}"),
    }
}

/// The rows below the watermark + 1 are deleted: the journal now starts
/// above the watermark, recovery's read offset, and the partition is not
/// opened, whether or not the record at the watermark was covered.
#[tokio::test]
async fn truncated_journal_fails_recovery() {
    let f = fixture().await;
    if skip_unless(
        f,
        Backend::Postgres,
        "Kafka has no supported way to truncate a journal from a test; \
         the unit tests of recovery cover both backends",
    ) {
        return;
    }
    let (storage, name, p, w, tail) = truncation_setup("snap-truncated").await;
    delete_journal_through(f, &name, p, w);
    let first_left = tail.iter().copied().find(|offset| *offset > w);
    let (_, end) = storage.reader().offsets(&name, p).await.unwrap();
    // With no record left above the watermark the start is the end.
    let start_at = first_left.unwrap_or(end);
    assert!(start_at > w, "nothing above the watermark: {start_at}, {w}");
    assert_truncated(&name, p, w, start_at).await;
}

/// Every row is deleted, through the last record of the journal: the agents
/// with records at or above the watermark have none left, so nothing can
/// show them missing record by record; the journal start (its end now) is
/// above the watermark, and the partition is not opened at snapshot state.
#[tokio::test]
async fn journal_truncated_through_its_last_record_fails_recovery() {
    let f = fixture().await;
    if skip_unless(
        f,
        Backend::Postgres,
        "Kafka has no supported way to truncate a journal from a test",
    ) {
        return;
    }
    let (storage, name, p, w, tail) = truncation_setup("snap-truncated-all").await;
    let last = *tail.last().unwrap();
    delete_journal_through(f, &name, p, last);
    let (start, end) = storage.reader().offsets(&name, p).await.unwrap();
    assert_eq!((start, end), (last + 1, last + 1));
    // Nothing is left to read, and a read from below the start fails.
    let reader = storage.reader();
    assert!(
        reader
            .read_partition(&name, p, start)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(reader.read_partition(&name, p, 0).await.is_err());
    assert_truncated(&name, p, w, end).await;
}

/// The journal is cut at its tail, below the watermark, and its counter
/// set back, as a journal restored from an older copy (or recreated) while
/// the snapshots were kept: the snapshots cover records the journal no
/// longer holds, and the partition is not opened.
#[tokio::test]
async fn journal_cut_below_the_watermark_fails_as_snapshots_ahead() {
    let f = fixture().await;
    if skip_unless(
        f,
        Backend::Postgres,
        "Kafka has no supported way to cut a journal's tail from a test; \
         the unit tests of recovery cover the check with a reader that fails as Kafka's does",
    ) {
        return;
    }
    let (storage, name, p, w, _) = truncation_setup("snap-ahead").await;
    assert!(w > 0, "watermark {w}");
    let cut = w - 1;
    f.postgres().unwrap().psql(
        r#"DELETE FROM truso.journal
           WHERE agent_type = :'t' AND partition = :'p' AND "offset" >= :'o';
           UPDATE truso.partitions SET journal_next = :'o'
           WHERE agent_type = :'t' AND partition = :'p'"#,
        &[("t", &name), ("p", &p.to_string()), ("o", &cut.to_string())],
    );
    let (first, end) = storage.reader().offsets(&name, p).await.unwrap();
    assert!(
        first <= cut && end == cut,
        "offsets ({first}, {end}), cut {cut}"
    );
    // Each agent's records have seqs from 1: a snapshot at `next_seq` covers
    // `next_seq - 1` of them.
    let covered: u64 = load(&storage, &name, p)
        .await
        .snapshots
        .iter()
        .map(|(_, record)| record.next_seq - 1)
        .sum();
    let needed = w.max(i64::try_from(covered).unwrap());

    let node = start(&name, "b", &Setup::default()).await;
    let err = ended(node)
        .await
        .expect_err("the node opened a partition its snapshots are ahead of");
    match &err {
        RuntimeError::SnapshotsAhead {
            agent_type,
            partition,
            needed: n,
            end: e,
        } => assert_eq!(
            (agent_type.as_str(), *partition, *n, *e),
            (name.as_str(), p, needed, cut),
            "{err}"
        ),
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn takeover_after_snapshot_only_units_recovers_the_same_state() {
    let (storage, name, mut d) = setup("snap-extra-units").await;
    let idle = agents_per_partition("idle", 350);
    let probes = agents_per_partition("probe", 1);
    // Under policy `None` every agent stays dirty. A node with a policy then
    // replays the whole journal and finds more than 256 stragglers in each
    // partition at once, whatever the batches were: its forced pass commits
    // units that hold snapshots and the watermark only.
    let off = Setup {
        policy: None,
        ..Setup::default()
    };
    let node = start(&name, "a", &off).await;
    d.puts(&idle, 1).await;
    d.report(&probes).await;
    stop(node).await;
    let node = start(&name, "a2", &Setup::default()).await;
    d.report(&probes).await;
    stop(node).await;

    let units = Log::global().lines(&name, "transaction committed");
    let a2 = node_id(&name, "a2");
    for p in 0..PARTITIONS {
        let extra = units
            .iter()
            .filter(|l| l["node_id"] == a2 && l["partition"] == p.to_string())
            .filter(|l| l["commands"] == "0" && l["snapshots"] != "0")
            .count();
        assert!(extra >= 1, "partition {p}: no unit of snapshots only");
    }
    let bound = bound(POLICY, BatchOptions::default().max_commands);
    let parts = assert_within_bound(&storage, &name, bound).await;
    for (p, (_, snaps)) in (0..PARTITIONS).zip(&parts) {
        let of_idle: Vec<&SnapshotRecord> = idle
            .iter()
            .filter(|a| partition_for(a, PARTITIONS) == p)
            .filter_map(|a| snapshot(snaps, a))
            .collect();
        assert!(
            of_idle.len() > 256,
            "partition {p}: {} idle snapshots",
            of_idle.len()
        );
        // Seqs start at 1: each covers the agent's two records.
        assert!(of_idle.iter().all(|r| r.next_seq == 3), "partition {p}");
    }

    let node = start(&name, "b", &Setup::default()).await;
    let reported: Vec<String> = idle.iter().chain(&probes).cloned().collect();
    d.assert_reports(&reported).await;
    stop(node).await;
    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    assert_eq!(recovered.len(), PARTITIONS as usize, "{recovered:?}");
    for r in &recovered {
        assert!(r.from_snapshots > 256, "{r:?}");
        assert!(i64::try_from(r.replayed).unwrap() <= bound, "{r:?}");
    }
    assert_checked(&storage, &name, None).await;
}

#[tokio::test]
async fn restart_with_nothing_above_the_watermark_recovers_and_then_processes() {
    let (storage, name, mut d) = setup("snap-empty-tail").await;
    // `max_lag` 0: before each batch every dirty agent is snapshotted, and
    // any advance of the watermark is written. Encrypted, to erase.
    let setup = Setup {
        policy: Some(SnapshotPolicy {
            every: 5,
            max_lag: 0,
        }),
        ..Setup::encrypted()
    };
    let all = agents_per_partition("agent", 4);
    let erased: Vec<String> = (0..PARTITIONS)
        .map(|p| agents("z", Some(p), 1).remove(0))
        .collect();
    let node = start(&name, "a", &setup).await;
    d.puts(&all, 3).await;
    d.report(&all).await;
    for z in &erased {
        d.client.send_json(z, &put("z")).await;
        d.client.erase(z).await.unwrap();
        erased_offset(&storage, &name, z).await;
    }
    stop(node).await;

    // Commands of erased agents only, there for the next node's first poll:
    // a batch that appends no journal record and covers every dirty agent,
    // so its watermark is the journal head.
    for z in &erased {
        for _ in 0..4 {
            d.client.send_json(z, &put("after")).await;
        }
    }
    let node = start(&name, "a2", &setup).await;
    dead_of(&storage, &name, DeadReason::Erased, 4 * erased.len()).await;
    stop(node).await;
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        let w = assert_covered(p, &records, &snaps).expect("a watermark");
        let (_, end) = storage.reader().offsets(&name, p).await.unwrap();
        assert!(
            end_of(&records) <= w && w <= end,
            "partition {p}: watermark {w}, last record before {}, end {end}",
            end_of(&records)
        );
    }

    // Recovery reads no journal record; then the node processes as usual.
    let node = start(&name, "b", &setup).await;
    d.assert_reports(&all).await;
    d.puts(&all, 2).await;
    d.assert_reports(&all).await;
    stop(node).await;
    let recovered = Log::global().recovered(&name, &node_id(&name, "b"));
    assert_eq!(recovered.len(), PARTITIONS as usize, "{recovered:?}");
    assert!(
        recovered
            .iter()
            .all(|r| r.replayed == 0 && r.from_snapshots > 0),
        "{recovered:?}"
    );

    let node = start(&name, "c", &setup).await;
    d.assert_reports(&all).await;
    stop(node).await;
    for p in 0..PARTITIONS {
        let records = partition_journal(&storage, &name, p).await;
        let snaps = load(&storage, &name, p).await;
        assert_covered(p, &records, &snaps).expect("a watermark");
    }
    assert_checked(&storage, &name, None).await;
}

// ---- Measurement -----------------------------------------------------------

/// Agents the measurement spreads its commands over.
const MEASURE_AGENTS: usize = 1000;
/// Commands in flight at once while a backlog is sent.
const SEND_CONCURRENCY: usize = 512;
/// Upper bound on sending or processing one backlog, or on one takeover,
/// in the measurement.
const LONG: Duration = Duration::from_secs(3 * 3600);

/// The comma-separated numbers of environment variable `var`, or `default`
/// if it is unset.
fn env_numbers(var: &str, default: &[usize]) -> Vec<usize> {
    match std::env::var(var) {
        Ok(v) => v
            .split(',')
            .map(|n| {
                n.trim()
                    .parse()
                    .unwrap_or_else(|_| panic!("{var}={v}: expected numbers"))
            })
            .collect(),
        Err(_) => default.to_vec(),
    }
}

/// The median of `values`, which must not be empty.
fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

/// Sends `puts` `Put`s to each of `agents`, `SEND_CONCURRENCY` at a time (an
/// agent's `Put`s may be stored in any order), then, once all are stored,
/// a `Report` to each. Each input appends two journal records (input and
/// event or output), so a node that processes the backlog appends
/// `2 × agents × (puts + 1)` records.
async fn send_backlog(client: &CommandClient, agents: &[String], puts: usize) {
    use futures::stream::{self, StreamExt};
    let sends = (0..puts).flat_map(|i| agents.iter().map(move |a| (a, i)));
    stream::iter(sends)
        .map(|(a, i)| async move { client.send_json(a, &put(format!("{a} {i}"))).await })
        .buffer_unordered(SEND_CONCURRENCY)
        .collect::<Vec<()>>()
        .await;
    stream::iter(agents)
        .map(|a| client.send_json(a, &Cmd::Report))
        .buffer_unordered(SEND_CONCURRENCY)
        .collect::<Vec<()>>()
        .await;
}

/// Waits until `client` reads one output of each of `agents`: the backlog
/// of [`send_backlog`] is processed.
async fn backlog_processed(client: &CommandClient, agents: &[String]) {
    let outs = client.outputs::<Report>(agents.len(), LONG).await;
    assert_eq!(outs.len(), agents.len(), "reports");
}

/// Waits until node `label` of `name` logged "partition recovered" for each
/// partition; returns those lines.
async fn recovery_lines(name: &str, label: &str) -> Vec<HashMap<String, String>> {
    let node = node_id(name, label);
    timeout(LONG, async {
        loop {
            let lines: Vec<_> = Log::global()
                .lines(name, "partition recovered")
                .into_iter()
                .filter(|l| l.get("node_id") == Some(&node))
                .collect();
            if lines.len() == PARTITIONS as usize {
                return lines;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the partitions were not recovered")
}

/// One takeover of a whole agent type by a node without a store.
struct Takeover {
    /// From starting the node to both "partition recovered" lines seen.
    wall_ms: f64,
    /// The largest `took_ms` of the partitions' recovery lines.
    took_ms: f64,
    /// Journal records folded, both partitions.
    replayed: usize,
    /// Snapshots recovery started from, both partitions.
    from_snapshots: usize,
}

/// Starts node `label` of `name` with `setup` and the memory store, waits
/// until it recovered both partitions, and stops it.
async fn takeover(name: &str, label: &str, setup: &Setup) -> Takeover {
    let started = Instant::now();
    let node = start(name, label, setup).await;
    let lines = recovery_lines(name, label).await;
    let wall_ms = started.elapsed().as_secs_f64() * 1_000.0;
    stop(node).await;
    let field = |l: &HashMap<String, String>, f: &str| -> f64 {
        l[f].parse()
            .unwrap_or_else(|_| panic!("{f} is not a number in {l:?}"))
    };
    Takeover {
        wall_ms,
        took_ms: lines
            .iter()
            .map(|l| field(l, "took_ms"))
            .fold(0.0, f64::max),
        replayed: lines.iter().map(|l| field(l, "replayed") as usize).sum(),
        from_snapshots: lines
            .iter()
            .map(|l| field(l, "from_snapshots") as usize)
            .sum(),
    }
}

/// The records stored for the snapshots of `name`, both partitions: on
/// Kafka the committed records of its snapshots topic (every snapshot and
/// watermark ever written, as long as compaction has not removed them),
/// counted by the broker's console consumer; on PostgreSQL the rows of its
/// `snapshots` table (one per agent; the watermark is a column of the
/// partition's row). `None` on Redpanda.
fn stored_snapshot_records(f: &StorageFixture, name: &str) -> Option<u64> {
    use std::process::Command;
    if let Some(pg) = f.postgres() {
        let n = pg.psql(
            "SELECT count(*) FROM truso.snapshots WHERE agent_type = :'t'",
            &[("t", name)],
        );
        return Some(n.parse().expect("a count"));
    }
    let bootstrap = f.kafka()?.config().bootstrap_servers;
    let port = bootstrap.rsplit(':').next().expect("a port");
    let ps = Command::new("docker")
        .args([
            "ps",
            "--filter",
            "label=truso.testkit.attempt",
            "--format",
            "{{.ID}} {{.Ports}}",
        ])
        .output()
        .expect("run docker ps");
    let ps = String::from_utf8_lossy(&ps.stdout);
    let container = ps
        .lines()
        .find(|l| l.contains(&format!(":{port}->")))?
        .split(' ')
        .next()?
        .to_owned();
    let out = Command::new("docker")
        .args([
            "exec",
            &container,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9093",
            "--topic",
            &format!("truso.{name}.snapshots"),
            "--from-beginning",
            "--isolation-level",
            "read_committed",
            "--timeout-ms",
            "10000",
            "--formatter-property",
            "print.value=false",
        ])
        .output()
        .expect("run the console consumer");
    let err = String::from_utf8_lossy(&out.stderr);
    let total = err
        .lines()
        .find_map(|l| l.strip_prefix("Processed a total of "))
        .unwrap_or_else(|| panic!("no total from the console consumer: {err}"));
    Some(
        total
            .trim_end_matches(" messages")
            .parse()
            .expect("a message count"),
    )
}

/// What a node without a store pays to take over a journal of each length
/// of `TRUSO_MEASURE_RECORDS` (default 10 000, 100 000, 1 000 000 records)
/// with snapshots off and on (the default policy), and how many commands a
/// second one node processes with `every` = 1, 100 and snapshots off. Each
/// takeover is repeated `TRUSO_MEASURE_RUNS` times (default 3) on the same
/// journal; each throughput run (`TRUSO_MEASURE_COMMANDS` commands, default
/// 20 000, plus one `Report` per agent) uses a new agent type. Prints two
/// tables; asserts only that a full replay folds the records expected.
///
/// Run with `--ignored --nocapture`, on each backend.
#[tokio::test]
#[ignore = "measurement: minutes to hours; run by hand with --ignored --nocapture"]
async fn measure_takeover_and_throughput() {
    let records = env_numbers("TRUSO_MEASURE_RECORDS", &[10_000, 100_000, 1_000_000]);
    let runs = env_numbers("TRUSO_MEASURE_RUNS", &[3])[0];
    let commands = env_numbers("TRUSO_MEASURE_COMMANDS", &[20_000])[0];
    let f = fixture().await;
    let all = agents("m", None, MEASURE_AGENTS);
    let mut takeovers = Vec::new();
    for &n in &records {
        // Two records per input: `puts` Puts and one Report per agent.
        let puts = (n / 2 / MEASURE_AGENTS)
            .checked_sub(1)
            .expect("too few records");
        for (mode, policy) in [("off", None), ("on", Some(SnapshotPolicy::default()))] {
            let (storage, name, d) = setup(&format!("measure-{mode}")).await;
            let setup = Setup {
                policy,
                ..Setup::default()
            };
            let fill_started = Instant::now();
            timeout(LONG, send_backlog(&d.client, &all, puts))
                .await
                .expect("the backlog was not sent");
            let sent_s = fill_started.elapsed().as_secs_f64();
            let node = start(&name, "fill", &setup).await;
            backlog_processed(&d.client, &all).await;
            stop(node).await;
            let fill_s = fill_started.elapsed().as_secs_f64();
            let mut kept = 0;
            let load_started = Instant::now();
            for p in 0..PARTITIONS {
                kept += load(&storage, &name, p).await.snapshots.len();
            }
            let load_ms = load_started.elapsed().as_secs_f64() * 1_000.0;
            let stored = stored_snapshot_records(f, &name);
            let mut results = Vec::new();
            for run in 0..runs {
                let t = takeover(&name, &format!("t{run}"), &setup).await;
                if policy.is_none() {
                    assert_eq!(
                        t.replayed,
                        2 * MEASURE_AGENTS * (puts + 1),
                        "journal records"
                    );
                }
                results.push(t);
            }
            eprintln!(
                "filled {name}: {n} records, sent in {sent_s:.1} s, processed by {fill_s:.1} s"
            );
            takeovers.push((n, mode, kept, stored, load_ms, results));
        }
    }

    let mut throughput = Vec::new();
    for (label, policy) in [
        (
            "1",
            Some(SnapshotPolicy {
                every: 1,
                ..SnapshotPolicy::default()
            }),
        ),
        ("100", Some(SnapshotPolicy::default())),
        ("off", None),
    ] {
        let mut rates = Vec::new();
        for _ in 0..runs {
            let (_, name, d) = setup(&format!("measure-rate-{label}")).await;
            let puts = commands / MEASURE_AGENTS;
            timeout(LONG, send_backlog(&d.client, &all, puts))
                .await
                .expect("the backlog was not sent");
            let setup = Setup {
                policy,
                ..Setup::default()
            };
            let node = start(&name, "rate", &setup).await;
            recovery_lines(&name, "rate").await;
            let started = Instant::now();
            backlog_processed(&d.client, &all).await;
            let secs = started.elapsed().as_secs_f64();
            stop(node).await;
            rates.push((MEASURE_AGENTS * (puts + 1)) as f64 / secs);
        }
        throughput.push((label, rates));
    }

    println!(
        "\nTakeover of a node without a store ({}, {MEASURE_AGENTS} agents, {PARTITIONS} \
         partitions, {runs} runs per row; times in ms, median [min-max])",
        f.backend().name()
    );
    println!(
        "| journal records | snapshots | stored snapshot records | snapshots kept | \
         snapshot load ms | records replayed | from snapshots | took_ms | wall ms to recovered |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    for (n, mode, kept, stored, load_ms, results) in &takeovers {
        let took: Vec<f64> = results.iter().map(|t| t.took_ms).collect();
        let wall: Vec<f64> = results.iter().map(|t| t.wall_ms).collect();
        let range = |v: &[f64]| {
            let (lo, hi) = (
                v.iter().copied().fold(f64::MAX, f64::min),
                v.iter().copied().fold(0.0, f64::max),
            );
            format!("{:.0} [{lo:.0}-{hi:.0}]", median(v))
        };
        let stored = stored.map_or_else(|| "n/a".to_owned(), |s| s.to_string());
        println!(
            "| {n} | {mode} | {stored} | {kept} | {load_ms:.0} | {} | {} | {} | {} |",
            results[0].replayed,
            results[0].from_snapshots,
            range(&took),
            range(&wall)
        );
    }
    println!(
        "\nCommands per second, one node ({}, {MEASURE_AGENTS} agents, {} commands per run, \
         default batches, {runs} runs; median [min-max])",
        f.backend().name(),
        MEASURE_AGENTS * (commands / MEASURE_AGENTS + 1)
    );
    println!("| every | commands/s |");
    println!("|---|---|");
    for (label, rates) in &throughput {
        let lo = rates.iter().copied().fold(f64::MAX, f64::min);
        let hi = rates.iter().copied().fold(0.0, f64::max);
        println!("| {label} | {:.0} [{lo:.0}-{hi:.0}] |", median(rates));
    }
}
