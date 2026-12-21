//! Schema evolution (M3b) across node versions, on the storage of
//! `TRUSO_TEST_STORAGE`, through the public API only. A node of one schema
//! version writes the journal and snapshots; the node that follows runs
//! another version of the same agent type on the same storage. "Without a
//! store" is a fresh state directory; "on a V2 state directory" is the
//! directory of the V2 node that stopped, whose store a V1 node wipes; "with
//! its own store" is the V1 node's own directory, whose store it keeps.
//!
//! The tests try to break the claims: a newer node opens older snapshots
//! through the state migration without replaying, and leaves them at their
//! version until the agent next commits; a store of another schema version is
//! wiped and rebuilt, never migrated; a node without a migration replays the
//! whole journal; an older node refuses newer records and snapshots and
//! leaves the journal as it was; a call pending across an upgrade is resolved
//! once; an encrypted type's events, state and failures leave no plaintext in
//! any log line or error.

use std::collections::BTreeMap;
use std::future::Future;
use std::panic;
use std::path::Path;
use std::pin::Pin;
#[cfg(feature = "redb")]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, OnceLock};
use std::time::Duration;

use futures::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::{OnceCell, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Metadata};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use truso_core::{
    Agent, AgentCell, Ctx, Decision, Envelope, Input, Kind, LlmOutput, LlmRequest, ReplayError,
    SchemaError, apply_journal,
};
use truso_effects::{FakeLlm, LlmError, LlmProvider};
use truso_runtime::{AgentOptions, Node, NodeBuilder, RuntimeError, SnapshotPolicy};
#[cfg(feature = "redb")]
use truso_state::{Entry, StateError, StateStore, WriteOp};
use truso_storage::{SnapshotRecord, Storage, partition_for};
use truso_testkit::{CommandClient, JournalChecker, StorageFixture};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of the agent type in these tests.
const PARTITIONS: i32 = 2;
/// Upper bound on any wait for the node or the backend.
const T: Duration = Duration::from_secs(60);
/// Text the encryption test puts in events and state: no captured log line
/// and no error text may hold it.
const MARKER: &str = "SECRET-MARKER";
/// Snapshot after every record; the lag bound is far above the journals of
/// these tests, so no forced pass rewrites an agent that sits idle.
const EVERY_RECORD: SnapshotPolicy = SnapshotPolicy {
    every: 1,
    max_lag: 100_000,
};
/// The message of the panic [`V2PanicUpcast`] raises on purpose.
const BOOM: &str = "test boom";
/// The log message of a recovery that ignored the snapshots.
const IGNORED: &str = "snapshots ignored; the whole journal was replayed";

// ---- The agents ------------------------------------------------------------
//
// Two agents of one type, differing in `SCHEMA_VERSION`. V1 events are
// `{"Added":{"amount":5}}` and its state `{"value":5}`; V2 events are
// `{"Added":{"amount":5,"source":"..."}}` and its state `{"total":5}`. Both
// take `Add` and `Report` commands, and `Ask`, which calls the LLM and adds
// the length of its answer. An `Add` may carry a `note`, which the state
// keeps and a report shows.

#[derive(Serialize, Deserialize, Clone)]
enum Cmd {
    Add {
        amount: i64,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        note: String,
    },
    Ask {
        text: String,
    },
    Report,
}

/// What a report holds, whatever the version.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct Reported {
    total: i64,
    #[serde(default)]
    notes: Vec<String>,
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct V1State {
    value: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    notes: Vec<String>,
}

#[derive(Serialize, Deserialize)]
enum V1Event {
    Added {
        amount: i64,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        note: String,
    },
}

/// The agent at schema version 1.
struct V1;

impl Agent for V1 {
    const TYPE: &'static str = "versioned";
    const SCHEMA_VERSION: u32 = 1;
    type State = V1State;
    type Command = Cmd;
    type Event = V1Event;

    fn handle(state: &V1State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<V1Event> {
        match input {
            Input::Command(Cmd::Add { amount, note }) => {
                Decision::Accept(vec![V1Event::Added { amount, note }])
            }
            Input::Command(Cmd::Ask { text }) => {
                ctx.call_llm(LlmRequest::prompt("fake", text, 64));
                Decision::Accept(vec![])
            }
            Input::Command(Cmd::Report) => {
                ctx.emit(&Reported {
                    total: state.value,
                    notes: state.notes.clone(),
                });
                Decision::Accept(vec![])
            }
            Input::LlmResult(result) => Decision::Accept(vec![V1Event::Added {
                amount: i64::try_from(result.text().len()).unwrap(),
                note: String::new(),
            }]),
            _ => Decision::Reject("unexpected input".to_owned()),
        }
    }

    fn apply(state: &mut V1State, event: &V1Event) {
        let V1Event::Added { amount, note } = event;
        state.value += amount;
        if !note.is_empty() {
            state.notes.push(note.clone());
        }
    }
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct V2State {
    total: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    notes: Vec<String>,
}

#[derive(Serialize, Deserialize)]
enum V2Event {
    Added {
        amount: i64,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        note: String,
        source: String,
    },
}

/// A schema hook of the later agents.
type Upcast = fn(u32, Value) -> Result<Value, SchemaError>;
type Migrate = fn(u32, Value) -> Result<Option<Value>, SchemaError>;

/// The upcast of every later agent: inserts `"source":"legacy"` into an
/// `Added` event.
fn legacy_source(_from: u32, mut event: Value) -> Result<Value, SchemaError> {
    let added = event
        .get_mut("Added")
        .and_then(Value::as_object_mut)
        .ok_or(SchemaError::new("not an Added event"))?;
    added.insert("source".to_owned(), json!("legacy"));
    Ok(event)
}

/// The migration of [`V2`]: `{"value":n}` becomes `{"total":n}`, the notes
/// stay.
fn value_to_total(_from: u32, mut state: Value) -> Result<Option<Value>, SchemaError> {
    let Some(object) = state.as_object_mut() else {
        return Ok(None);
    };
    let Some(value) = object.remove("value") else {
        return Ok(None);
    };
    object.insert("total".to_owned(), value);
    Ok(Some(state))
}

/// Defines an agent of the later shape at schema version 2 with the given
/// schema hooks.
macro_rules! v2_agent {
    ($(#[$doc:meta])* $name:ident, $upcast:expr, $migrate:expr) => {
        $(#[$doc])*
        struct $name;

        impl Agent for $name {
            const TYPE: &'static str = "versioned";
            const SCHEMA_VERSION: u32 = 2;
            type State = V2State;
            type Command = Cmd;
            type Event = V2Event;

            fn handle(state: &V2State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<V2Event> {
                match input {
                    Input::Command(Cmd::Add { amount, note }) => {
                        Decision::Accept(vec![V2Event::Added {
                            amount,
                            note,
                            source: "live".to_owned(),
                        }])
                    }
                    Input::Command(Cmd::Ask { text }) => {
                        ctx.call_llm(LlmRequest::prompt("fake", text, 64));
                        Decision::Accept(vec![])
                    }
                    Input::Command(Cmd::Report) => {
                        ctx.emit(&Reported {
                            total: state.total,
                            notes: state.notes.clone(),
                        });
                        Decision::Accept(vec![])
                    }
                    Input::LlmResult(result) => Decision::Accept(vec![V2Event::Added {
                        amount: i64::try_from(result.text().len()).unwrap(),
                        note: String::new(),
                        source: "live".to_owned(),
                    }]),
                    _ => Decision::Reject("unexpected input".to_owned()),
                }
            }

            fn apply(state: &mut V2State, event: &V2Event) {
                let V2Event::Added { amount, note, .. } = event;
                state.total += amount;
                if !note.is_empty() {
                    state.notes.push(note.clone());
                }
            }

            fn upcast_event(from: u32, event: Value) -> Result<Value, SchemaError> {
                let upcast: Upcast = $upcast;
                upcast(from, event)
            }

            fn migrate_state(from: u32, state: Value) -> Result<Option<Value>, SchemaError> {
                let migrate: Migrate = $migrate;
                migrate(from, state)
            }
        }
    };
}

v2_agent!(
    /// The agent at schema version 2, with both hooks.
    V2,
    legacy_source,
    value_to_total
);
v2_agent!(
    /// [`V2`] without a state migration (upcaster only).
    V2NoMigration,
    legacy_source,
    |_, _| Ok(None)
);
v2_agent!(
    /// [`V2`] whose upcaster panics with [`BOOM`].
    V2PanicUpcast,
    |_, _| panic!("{BOOM}"),
    value_to_total
);

/// Keeps the panic output of [`V2PanicUpcast`] out of the test output; every
/// other panic reaches the hook installed before.
fn silence_boom() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            let payload = info.payload();
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
            if message != Some(BOOM) {
                previous(info);
            }
        }));
    });
}

// ---- The LLM ---------------------------------------------------------------

/// An LLM provider that answers like [`FakeLlm`] once it is released: each
/// call signals `started` and waits for a permit of `release`.
struct Held {
    inner: FakeLlm,
    started: tokio::sync::Notify,
    release: Semaphore,
}

impl Held {
    fn new() -> Arc<Held> {
        Arc::new(Held {
            inner: FakeLlm::new(),
            started: tokio::sync::Notify::new(),
            release: Semaphore::new(0),
        })
    }
}

impl LlmProvider for Held {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(async move {
            self.started.notify_one();
            self.release
                .acquire()
                .await
                .expect("the semaphore is never closed")
                .forget();
            self.inner.complete(req).await
        })
    }
}

// ---- Log capture -----------------------------------------------------------

/// The log lines of the whole process at debug and above, captured by the
/// global subscriber's only layer: the lines that name an agent type, as
/// their fields (the message under `message`, the level under `level`), and
/// every event or span field set that holds [`MARKER`], rendered.
#[derive(Clone, Default)]
struct Log {
    lines: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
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

    /// The lines of agent type `name` with message `message` that node
    /// `node` logged, in order.
    fn lines(&self, name: &str, node: &str, message: &str) -> Vec<BTreeMap<String, String>> {
        let lines = self.lines.lock().unwrap();
        lines
            .iter()
            .filter(|l| l.get("agent_type").map(String::as_str) == Some(name))
            .filter(|l| l.get("node_id").map(String::as_str) == Some(&node_id(name, node)))
            .filter(|l| l["message"] == message)
            .cloned()
            .collect()
    }

    /// What node `node` logged on recovering partitions of agent type
    /// `name`, one entry per recovery, in order.
    fn recovered(&self, name: &str, node: &str) -> Vec<Recovery> {
        let field = |l: &BTreeMap<String, String>, field: &str| -> String {
            l.get(field)
                .unwrap_or_else(|| panic!("no {field} in {l:?}"))
                .clone()
        };
        let number = |l: &BTreeMap<String, String>, f: &str| -> usize {
            field(l, f)
                .parse()
                .unwrap_or_else(|_| panic!("{f} is not a number in {l:?}"))
        };
        self.lines(name, node, "partition recovered")
            .iter()
            .map(|l| Recovery {
                replayed: number(l, "replayed"),
                from_snapshots: number(l, "from_snapshots"),
                wiped: field(l, "wiped") == "true",
            })
            .collect()
    }

    /// The captured field sets that hold [`MARKER`].
    fn leaks(&self) -> Vec<String> {
        self.leaks.lock().unwrap().clone()
    }

    fn check(&self, fields: &BTreeMap<String, String>) {
        if fields
            .iter()
            .any(|(k, v)| k.contains(MARKER) || v.contains(MARKER))
        {
            self.leaks.lock().unwrap().push(format!("{fields:?}"));
        }
    }
}

/// One "partition recovered" line.
#[derive(Debug)]
struct Recovery {
    replayed: usize,
    from_snapshots: usize,
    wiped: bool,
}

/// The fields of one log line or span, as text.
#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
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
    llm: Option<Arc<dyn LlmProvider>>,
}

impl Setup {
    /// Snapshots after every record, no encryption, no LLM.
    fn snapshots() -> Setup {
        Setup {
            policy: Some(EVERY_RECORD),
            encrypted: false,
            llm: None,
        }
    }

    /// No snapshots, no encryption, no LLM.
    fn journal_only() -> Setup {
        Setup {
            policy: None,
            ..Setup::snapshots()
        }
    }

    fn encrypted(mut self) -> Setup {
        self.encrypted = true;
        self
    }

    fn with_llm(mut self, llm: &Arc<Held>) -> Setup {
        let llm: Arc<dyn LlmProvider> = llm.clone();
        self.llm = Some(llm);
        self
    }

    fn options(&self, name: &str) -> AgentOptions {
        AgentOptions::new(PARTITIONS)
            .name(name)
            .encrypted(self.encrypted)
            .snapshots(self.policy)
    }
}

/// The id of node `label` of agent type `name`.
fn node_id(name: &str, label: &str) -> String {
    format!("{name}-{label}")
}

/// Starts node `label` running agent `A` as agent type `name`, with its
/// state stores in `dir`.
async fn start<A: Agent>(name: &str, label: &str, dir: &Path, setup: &Setup) -> Running {
    let mut builder: NodeBuilder = Node::builder()
        .storage(fixture().await.storage())
        .node_id(node_id(name, label))
        .state_dir(dir);
    if let Some(llm) = &setup.llm {
        builder = builder.llm(Arc::clone(llm));
    }
    let node = builder.register::<A>(setup.options(name)).build().unwrap();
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

/// Waits for `node` to end on its own; returns how it ended.
async fn ended(node: Running) -> Result<(), RuntimeError> {
    let Running { stop, handle } = node;
    let result = timeout(T, handle).await.expect("node did not end").unwrap();
    // Held until here: dropping it would stop the node.
    drop(stop);
    result
}

/// Waits until node `label` has recovered every partition; returns the
/// recoveries.
async fn recovered(name: &str, label: &str) -> Vec<Recovery> {
    timeout(T, async {
        loop {
            let found = Log::global().recovered(name, label);
            if found.len() >= PARTITIONS as usize {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the node did not recover its partitions")
}

/// The state directory of a node.
fn state_dir() -> TempDir {
    tempfile::tempdir().expect("a state directory")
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

/// Sends commands and keeps what each agent must report once they are
/// processed.
struct Driver {
    client: CommandClient,
    expected: BTreeMap<String, Reported>,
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

    /// Sends `n` `Add`s to each of `agents` (the i-th adds i + 1, each with
    /// `note` if it is not empty), each agent's commands in order and the
    /// agents concurrently.
    async fn adds(&mut self, agents: &[String], n: i64, note: &str) {
        for agent in agents {
            let expected = self.expected.entry(agent.clone()).or_default();
            expected.total += (1..=n).sum::<i64>();
            if !note.is_empty() {
                expected.notes.extend((0..n).map(|_| note.to_owned()));
            }
        }
        let client = &self.client;
        join_all(agents.iter().map(|agent| async move {
            for i in 1..=n {
                let add = Cmd::Add {
                    amount: i,
                    note: note.to_owned(),
                };
                client.send_json(agent, &add).await;
            }
        }))
        .await;
    }

    /// Sends a `Report` to each of `agents` and waits for it; returns the
    /// latest report of each agent reported so far.
    async fn report(&mut self, agents: &[String]) -> BTreeMap<String, Reported> {
        for agent in agents {
            self.client.send_json(agent, &Cmd::Report).await;
        }
        self.outputs += agents.len();
        let outs = self.client.outputs::<Reported>(self.outputs, T).await;
        assert_eq!(outs.len(), self.outputs, "reports");
        let mut latest: BTreeMap<String, (u64, Reported)> = BTreeMap::new();
        for (agent, seq, report) in outs {
            if latest.get(&agent).is_none_or(|(s, _)| *s < seq) {
                latest.insert(agent, (seq, report));
            }
        }
        latest.into_iter().map(|(a, (_, r))| (a, r)).collect()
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
            if agents.iter().all(|a| got.get(a) == Some(&self.expected[a])) {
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

/// `n` agent ids `{prefix}-{i}` of each partition.
fn agents_per_partition(prefix: &str, n: usize) -> Vec<String> {
    (0..PARTITIONS)
        .flat_map(|p| {
            (0..)
                .map(|i| format!("{prefix}-{i}"))
                .filter(move |id| partition_for(id, PARTITIONS) == p)
                .take(n)
        })
        .collect()
}

/// `n` agent ids `{prefix}-{i}`.
fn agents(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}-{i}")).collect()
}

/// A V1 node on `dir` takes 5 `Add`s for each of `agents` (one note each if
/// `note` is not empty), reports them and stops.
async fn write_v1(
    d: &mut Driver,
    name: &str,
    dir: &Path,
    setup: &Setup,
    agents: &[String],
    note: &str,
) {
    let node = start::<V1>(name, "v1", dir, setup).await;
    d.adds(agents, 5, note).await;
    d.assert_reports(agents).await;
    stop(node).await;
}

// ---- Storage readers -------------------------------------------------------

/// Every journal record of partition `p` of `name`, with its offset.
async fn partition_journal(storage: &Arc<dyn Storage>, name: &str, p: i32) -> Vec<(i64, Envelope)> {
    timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap()
}

/// Every journal record of `name`, per partition.
async fn journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Vec<(i64, Envelope)>> {
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        all.push(partition_journal(storage, name, p).await);
    }
    all
}

/// The committed snapshot of every agent of `name`.
async fn snapshots_of(storage: &Arc<dyn Storage>, name: &str) -> BTreeMap<String, SnapshotRecord> {
    let mut all = BTreeMap::new();
    for p in 0..PARTITIONS {
        let loaded = timeout(T, storage.snapshots().load(name, p))
            .await
            .expect("the snapshot load did not end")
            .unwrap();
        all.extend(loaded.snapshots);
    }
    all
}

/// The total of `agent` folded from its committed journal as agent `A`.
async fn folded_total<A: Agent<State = V2State>>(
    storage: &Arc<dyn Storage>,
    name: &str,
    agent: &str,
) -> i64 {
    let p = partition_for(agent, PARTITIONS);
    let mut cell = AgentCell::<A>::default();
    for (_, env) in partition_journal(storage, name, p).await {
        if env.agent_id == agent {
            apply_journal(&mut cell, &env).unwrap();
        }
    }
    cell.state.total
}

/// Asserts that the journal checker finds the history of `name` clean.
async fn assert_checked(storage: &Arc<dyn Storage>, name: &str) {
    let report = timeout(T, JournalChecker::check(storage.as_ref(), name, PARTITIONS))
        .await
        .expect("the check did not end")
        .unwrap();
    assert!(
        report.violations.is_empty(),
        "journal invariant violations: {:#?}",
        report.violations
    );
}

/// Asserts that every agent has a snapshot at schema version `version`.
fn assert_all_at(snaps: &BTreeMap<String, SnapshotRecord>, agents: &[String], version: u32) {
    for agent in agents {
        let record = snaps
            .get(agent)
            .unwrap_or_else(|| panic!("no snapshot of {agent}"));
        assert_eq!(record.schema_version, version, "snapshot of {agent}");
    }
}

// ---- Tests -----------------------------------------------------------------

#[tokio::test]
async fn v2_node_recovers_v1_snapshots_without_a_full_replay() {
    let (storage, name, mut d) = setup("schema-from-snaps").await;
    let all = agents("agent", 20);
    let (v1_dir, v2_dir) = (state_dir(), state_dir());
    write_v1(&mut d, &name, v1_dir.path(), &Setup::snapshots(), &all, "").await;
    let before = snapshots_of(&storage, &name).await;
    assert_eq!(before.len(), all.len());
    assert_all_at(&before, &all, 1);

    let node = start::<V2>(&name, "v2", v2_dir.path(), &Setup::snapshots()).await;
    let recoveries = recovered(&name, "v2").await;
    assert_eq!(recoveries.len(), PARTITIONS as usize, "{recoveries:?}");
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, all.len(), "{recoveries:?}");
    assert!(
        Log::global().lines(&name, "v2", IGNORED).is_empty(),
        "snapshots were ignored"
    );
    // Opening a snapshot rewrites nothing: it stays at its version until its
    // agent commits.
    assert_eq!(snapshots_of(&storage, &name).await, before);

    d.assert_reports(&all).await;
    stop(node).await;
    for agent in &all {
        assert_eq!(folded_total::<V2>(&storage, &name, agent).await, 15);
    }
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn migrated_agent_is_next_snapshotted_at_v2_and_an_idle_one_stays_at_v1() {
    let (storage, name, mut d) = setup("schema-next-snap").await;
    let all = agents("agent", 20);
    let (v1_dir, first_dir, second_dir) = (state_dir(), state_dir(), state_dir());
    write_v1(&mut d, &name, v1_dir.path(), &Setup::snapshots(), &all, "").await;

    let node = start::<V2>(&name, "v2a", first_dir.path(), &Setup::snapshots()).await;
    d.adds(&all[..1], 1, "").await;
    d.assert_reports(&all[..1]).await;
    stop(node).await;
    let snaps = snapshots_of(&storage, &name).await;
    assert_all_at(&snaps, &all[..1], 2);
    assert_all_at(&snaps, &all[1..], 1);

    // Both kinds recover on a node without a store: `a-0` from its V2
    // snapshot, the others through the migration.
    let node = start::<V2>(&name, "v2b", second_dir.path(), &Setup::snapshots()).await;
    let recoveries = recovered(&name, "v2b").await;
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, all.len(), "{recoveries:?}");
    assert!(Log::global().lines(&name, "v2b", IGNORED).is_empty());
    d.assert_reports(&all).await;
    stop(node).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn v2_node_on_a_v1_state_directory_wipes_the_store_and_migrates_the_snapshots() {
    let (storage, name, mut d) = setup("schema-wipe").await;
    let all = agents("agent", 20);
    let dir = state_dir();
    write_v1(&mut d, &name, dir.path(), &Setup::snapshots(), &all, "").await;

    let node = start::<V2>(&name, "v2", dir.path(), &Setup::snapshots()).await;
    let recoveries = recovered(&name, "v2").await;
    assert!(recoveries.iter().all(|r| r.wiped), "{recoveries:?}");
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, all.len(), "{recoveries:?}");
    assert!(Log::global().lines(&name, "v2", IGNORED).is_empty());
    d.assert_reports(&all).await;
    stop(node).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn v2_node_without_a_migration_replays_everything() {
    let (storage, name, mut d) = setup("schema-no-migration").await;
    let all = agents("agent", 20);
    let (v1_dir, v2_dir) = (state_dir(), state_dir());
    write_v1(&mut d, &name, v1_dir.path(), &Setup::snapshots(), &all, "").await;
    let records: usize = journal(&storage, &name).await.iter().map(Vec::len).sum();

    let node = start::<V2NoMigration>(&name, "v2", v2_dir.path(), &Setup::snapshots()).await;
    let recoveries = recovered(&name, "v2").await;
    assert_eq!(
        recoveries.iter().map(|r| r.from_snapshots).sum::<usize>(),
        0,
        "{recoveries:?}"
    );
    assert_eq!(
        recoveries.iter().map(|r| r.replayed).sum::<usize>(),
        records,
        "{recoveries:?}"
    );
    let ignored = Log::global().lines(&name, "v2", IGNORED);
    assert_eq!(ignored.len(), PARTITIONS as usize, "{ignored:?}");
    for line in &ignored {
        assert_eq!(line["level"], "WARN", "{line:?}");
        assert!(
            line["reason"].contains("all snapshots are ignored"),
            "{line:?}"
        );
    }
    d.assert_reports(&all).await;
    stop(node).await;
    for agent in &all {
        assert_eq!(
            folded_total::<V2NoMigration>(&storage, &name, agent).await,
            15
        );
    }
    assert_checked(&storage, &name).await;
}

/// A V2 node writes records for agents of both partitions (with snapshots
/// if `snapshots`) and stops; a V1 node on a fresh state directory, or on
/// the V2 node's if `on_v2_dir`, then ends with the error `check` accepts.
/// The journal is as the V2 node left it, and a V2 node next resumes and
/// accepts a command.
///
/// On the V2 node's directory the V1 node does not use the store there: its
/// identity names schema version 2, so it is wiped and the partition is
/// recovered as without a store.
async fn v1_refuses_v2(snapshots: bool, on_v2_dir: bool, check: fn(&RuntimeError)) {
    let prefix = format!(
        "schema-refuse-{}-{}",
        u8::from(snapshots),
        u8::from(on_v2_dir)
    );
    let (storage, name, mut d) = setup(&prefix).await;
    let all = agents_per_partition("agent", 3);
    let v2_setup = if snapshots {
        Setup::snapshots()
    } else {
        Setup::journal_only()
    };
    let (v2_dir, other_dir) = (state_dir(), state_dir());
    let node = start::<V2>(&name, "v2a", v2_dir.path(), &v2_setup).await;
    d.adds(&all, 5, "").await;
    d.assert_reports(&all).await;
    stop(node).await;
    let before = journal(&storage, &name).await;
    let snaps = snapshots_of(&storage, &name).await;
    assert_eq!(snaps.is_empty(), !snapshots, "{snaps:?}");

    let dir = if on_v2_dir { &v2_dir } else { &other_dir };
    let node = start::<V1>(&name, "v1", dir.path(), &Setup::snapshots()).await;
    let err = ended(node)
        .await
        .expect_err("the V1 node accepted records of schema version 2");
    check(&err);
    assert_eq!(
        journal(&storage, &name).await,
        before,
        "the journal changed"
    );
    assert_eq!(
        snapshots_of(&storage, &name).await,
        snaps,
        "snapshots changed"
    );
    assert_checked(&storage, &name).await;

    let node = start::<V2>(&name, "v2b", dir.path(), &v2_setup).await;
    d.adds(&all[..1], 1, "").await;
    d.assert_reports(&all).await;
    stop(node).await;
    assert_checked(&storage, &name).await;
}

fn assert_newer_record(err: &RuntimeError) {
    match err {
        RuntimeError::Replay {
            source: ReplayError::NewerSchema { found, node },
            ..
        } => assert_eq!((*found, *node), (2, 1)),
        other => panic!("unexpected error: {other}"),
    }
}

fn assert_newer_snapshot(err: &RuntimeError) {
    match err {
        RuntimeError::SnapshotVersion {
            found_schema,
            node_schema,
            ..
        } => assert_eq!((*found_schema, *node_schema), (2, 1)),
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn v1_node_refuses_v2_records_without_a_store() {
    v1_refuses_v2(false, false, assert_newer_record).await;
}

#[tokio::test]
async fn v1_node_refuses_v2_records_on_a_v2_state_directory() {
    v1_refuses_v2(false, true, assert_newer_record).await;
}

#[tokio::test]
async fn v1_node_refuses_v2_snapshots_without_a_store() {
    v1_refuses_v2(true, false, assert_newer_snapshot).await;
}

#[tokio::test]
async fn v1_node_refuses_v2_snapshots_on_a_v2_state_directory() {
    v1_refuses_v2(true, true, assert_newer_snapshot).await;
}

/// A redb store that counts the times it is cleared: a wipe clears it.
#[cfg(feature = "redb")]
struct Watched {
    inner: truso_state::RedbStore,
    clears: Arc<AtomicUsize>,
}

#[cfg(feature = "redb")]
impl StateStore for Watched {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
        self.inner.get(key)
    }

    fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
        self.inner.write(batch)
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
        self.inner.scan_prefix(prefix)
    }

    fn clear(&mut self) -> Result<(), StateError> {
        self.clears.fetch_add(1, Ordering::SeqCst);
        self.inner.clear()
    }
}

/// A V1 node writes on its state directory and stops; a V2 node writes more
/// records for the same agents on another directory, without snapshots, and
/// stops. The V1 node restarts on its own directory: its store is valid
/// (identity V1, the last applied record in the journal), so recovery folds
/// the journal's tail through the store's catch-up and meets a V2 record.
#[cfg(feature = "redb")]
#[tokio::test]
async fn v1_node_with_its_own_store_refuses_newer_journal_records() {
    let (storage, name, mut d) = setup("schema-refuse-own-store").await;
    let all = agents_per_partition("agent", 3);
    let (v1_dir, v2_dir) = (state_dir(), state_dir());
    write_v1(
        &mut d,
        &name,
        v1_dir.path(),
        &Setup::journal_only(),
        &all,
        "",
    )
    .await;
    let node = start::<V2>(&name, "v2", v2_dir.path(), &Setup::journal_only()).await;
    d.adds(&all, 1, "").await;
    d.assert_reports(&all).await;
    stop(node).await;
    let before = journal(&storage, &name).await;
    assert!(snapshots_of(&storage, &name).await.is_empty());
    for partition in &before {
        assert!(
            partition.iter().any(|(_, e)| e.schema_version == 2),
            "a partition without a V2 record"
        );
    }

    // The V1 node again, on its own stores, watched for a wipe.
    let (opened, clears) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (root, counted, cleared) = (
        v1_dir.path().to_path_buf(),
        Arc::clone(&opened),
        Arc::clone(&clears),
    );
    let node = Node::builder()
        .storage(fixture().await.storage())
        .node_id(node_id(&name, "v1-again"))
        .store_factory(move |agent_type: &str, partition: i32| {
            let dir = root.join(agent_type).join(partition.to_string());
            let inner = truso_state::RedbStore::open(&dir)?;
            counted.fetch_add(1, Ordering::SeqCst);
            let store: Box<dyn StateStore> = Box::new(Watched {
                inner,
                clears: Arc::clone(&cleared),
            });
            Ok(store)
        })
        .register::<V1>(Setup::journal_only().options(&name))
        .build()
        .unwrap();
    let (stop_tx, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    let err = ended(Running {
        stop: stop_tx,
        handle,
    })
    .await
    .expect_err("the V1 node accepted records of schema version 2");
    assert_newer_record(&err);
    assert!(opened.load(Ordering::SeqCst) >= 1, "no store was opened");
    assert_eq!(
        clears.load(Ordering::SeqCst),
        0,
        "the store was wiped: recovery did not take the store path"
    );
    assert!(
        Log::global().recovered(&name, "v1-again").is_empty(),
        "a partition was recovered"
    );
    assert_eq!(
        journal(&storage, &name).await,
        before,
        "the journal changed"
    );
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn mid_task_upgrade_resolves_a_pending_call_once() {
    let (storage, name, mut d) = setup("schema-mid-task").await;
    let agent = "chat".to_owned();
    let both = std::slice::from_ref(&agent);
    let (v1_dir, v2_dir) = (state_dir(), state_dir());

    // The V1 node starts a call and never gets the reply.
    let held = Held::new();
    let node = start::<V1>(
        &name,
        "v1",
        v1_dir.path(),
        &Setup::snapshots().with_llm(&held),
    )
    .await;
    d.adds(both, 2, "").await;
    d.client
        .send_json(
            &agent,
            &Cmd::Ask {
                text: "hello".to_owned(),
            },
        )
        .await;
    timeout(T, held.started.notified())
        .await
        .expect("the LLM call was never started");
    stop(node).await;
    let pending = partition_journal(&storage, &name, partition_for(&agent, PARTITIONS)).await;
    let intents: Vec<&Envelope> = pending
        .iter()
        .map(|(_, e)| e)
        .filter(|e| e.kind() == Kind::LlmIntent)
        .collect();
    assert_eq!(intents.len(), 1);
    assert!(pending.iter().all(|(_, e)| e.kind() != Kind::LlmResult));
    let call_id = intents[0].call_id.clone().expect("a call id");

    // The V2 node resolves it once the reply is released.
    let held = Held::new();
    let node = start::<V2>(
        &name,
        "v2",
        v2_dir.path(),
        &Setup::snapshots().with_llm(&held),
    )
    .await;
    timeout(T, held.started.notified())
        .await
        .expect("the pending call was not made again");
    held.release.add_permits(1);
    // "echo: hello": the answer's length is added by the V2 agent.
    d.expected.get_mut(&agent).unwrap().total += 11;
    d.reports_reach_expected(both).await;
    stop(node).await;

    let records = partition_journal(&storage, &name, partition_for(&agent, PARTITIONS)).await;
    let results: Vec<&Envelope> = records
        .iter()
        .map(|(_, e)| e)
        .filter(|e| e.kind() == Kind::LlmResult)
        .collect();
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0].call_id.as_deref(), Some(call_id.as_str()));
    assert_eq!(folded_total::<V2>(&storage, &name, &agent).await, 3 + 11);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn encrypted_type_upcasts_and_migrates_without_plaintext_in_logs() {
    silence_boom();
    let (storage, name, mut d) = setup("schema-encrypted").await;
    let all = agents_per_partition("agent", 2);
    let setup_v1 = Setup::snapshots().encrypted();
    let (v1_dir, v2_dir) = (state_dir(), state_dir());
    write_v1(&mut d, &name, v1_dir.path(), &setup_v1, &all, MARKER).await;
    let node = start::<V2>(&name, "v2", v2_dir.path(), &setup_v1).await;
    // Opened through the migration, not a fallback to a full replay.
    let recoveries = recovered(&name, "v2").await;
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, all.len(), "{recoveries:?}");
    assert!(
        Log::global().lines(&name, "v2", IGNORED).is_empty(),
        "snapshots were ignored"
    );
    d.assert_reports(&all).await;
    stop(node).await;
    assert_checked(&storage, &name).await;

    // The same, replayed in full through the upcaster, then failing in it.
    let (storage, name, mut d) = setup("schema-encrypted-upcast").await;
    let setup_v1 = Setup::journal_only().encrypted();
    let (v1_dir, v2_dir, panic_dir) = (state_dir(), state_dir(), state_dir());
    write_v1(&mut d, &name, v1_dir.path(), &setup_v1, &all, MARKER).await;
    let node = start::<V2>(&name, "v2", v2_dir.path(), &setup_v1).await;
    d.assert_reports(&all).await;
    stop(node).await;

    let node = start::<V2PanicUpcast>(&name, "v2-panic", panic_dir.path(), &setup_v1).await;
    let err = ended(node)
        .await
        .expect_err("the upcaster panicked and the node went on");
    assert!(
        matches!(
            &err,
            RuntimeError::Replay {
                source: ReplayError::Upcast { from: 1, .. },
                ..
            }
        ),
        "unexpected error: {err}"
    );
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains(MARKER), "an error text holds the marker");
    }
    assert_checked(&storage, &name).await;
    let leaks = Log::global().leaks();
    assert!(leaks.is_empty(), "the log holds the marker: {leaks:?}");
}
