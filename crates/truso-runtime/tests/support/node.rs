//! Helpers shared by the node tests of timers and human waits (`waits.rs`)
//! and of messages between agents (`messages.rs`): the storage fixture, a
//! node of one agent type on a shared [`ManualClock`] ([`run`], [`stop`]),
//! the readers of its passivation metrics, and those of one agent's journal
//! and cell.
//!
//! Included by path from those two test crates only, so that every item
//! here is used by both and the other test crates do not build it.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use metrics::{Key, Level, Metadata};
use metrics_util::debugging::{DebugValue, Snapshotter};
use serde_json::Value;
use tempfile::TempDir;
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_core::{Agent, AgentCell, AgentId, Envelope, Kind, apply_journal};
use truso_effects::Tool;
use truso_runtime::{
    AgentOptions, BatchOptions, Clock, Node, Passivation, RuntimeError, SnapshotPolicy,
};
use truso_storage::{SnapshotRecord, Storage, partition_for};
use truso_testkit::{ManualClock, StorageFixture};

use crate::support::{Log, Recovery, node_id};

/// How many tests of a process run at once: each holds the connections of
/// one storage for its readers and of one per node, which for all tests
/// together would pass the 100 a PostgreSQL server allows.
const TESTS_AT_ONCE: usize = 6;
static SLOTS: Semaphore = Semaphore::const_new(TESTS_AT_ONCE);

/// Waits for one of the [`TESTS_AT_ONCE`] slots; the test holds it while it
/// runs.
pub async fn slot() -> SemaphorePermit<'static> {
    SLOTS.acquire().await.expect("the slots are never closed")
}

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

/// The storage fixture of the test process, started on first use.
pub async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// On Kafka, the group session timeout of every node: the broker's
/// minimum, so a partition moves soon after its owner leaves.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(6);
/// Upper bound on any wait for a node or the backend; rebalances wait for
/// every member to rejoin.
pub const T: Duration = Duration::from_secs(120);
/// How long a test waits, in real time, for something that must not come.
pub const QUIET: Duration = Duration::from_secs(2);
/// Every unit of work snapshots the agents it touches, so an agent's
/// committed snapshot is the node's own cell after its last input.
pub const EVERY_RECORD: SnapshotPolicy = SnapshotPolicy {
    every: 1,
    max_lag: 100_000,
};
/// Batching off: one command per transaction and no batch deadline, so no
/// batch waits on the manual clock.
pub const NO_BATCH: BatchOptions = BatchOptions {
    max_commands: 1,
    max_wait: Duration::ZERO,
};
/// An agent leaves memory after a minute without use ([`evict_idle`]).
pub const IDLE: Passivation = Passivation {
    idle_after: Some(Duration::from_secs(60)),
    max_resident: None,
    max_bytes: None,
};

// ---- Nodes -----------------------------------------------------------------

/// A node running in a spawned task.
pub struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// Starts node `label` running `A` as agent type `name`, deployed by
/// `opts`, on `clock`, its state stores in `dir`, with its own storage
/// clients and with `tools` registered.
pub fn run<A: Agent>(
    name: &str,
    label: &str,
    dir: &Path,
    opts: AgentOptions,
    clock: &ManualClock,
    tools: &[Arc<dyn Tool>],
) -> Running {
    let storage = STORAGE
        .get()
        .expect("the fixture is started")
        .storage_with_liveness_timeout(LIVENESS_TIMEOUT);
    let mut node = Node::builder();
    for tool in tools {
        node = node.tool(Arc::clone(tool));
    }
    let node = node
        .storage(storage)
        .node_id(node_id(name, label))
        .state_dir(dir)
        .clock(clock.clone())
        .register::<A>(opts.name(name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let who = node_id(name, label);
    let handle = tokio::spawn(async move {
        let stopped = async move {
            let _ = stopped.await;
        };
        let ended = node.run(stopped).await;
        if let Err(e) = &ended {
            // Shown if the test fails, which may be long before `stop`.
            eprintln!("node {who} stopped: {e}");
        }
        ended
    });
    Running { stop, handle }
}

/// Stops `node` and waits until its run has ended cleanly.
pub async fn stop(node: Running) {
    node.stop.send(()).unwrap();
    timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

/// Waits until node `label` has logged `n` partition recoveries; returns
/// them all.
pub async fn recovered_n(name: &str, label: &str, n: usize) -> Vec<Recovery> {
    timeout(T, async {
        loop {
            let found = Log::global().recovered(name, label);
            if found.len() >= n {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the node did not recover its partitions")
}

/// Asserts that a node with a fresh state directory recovered its agents by
/// replaying the journal, not from a snapshot or a local store.
pub fn assert_replayed(recoveries: &[Recovery]) {
    assert!(recoveries.iter().any(|r| r.replayed > 0), "{recoveries:?}");
    assert!(
        recoveries.iter().all(|r| r.from_snapshots == 0 && !r.wiped),
        "{recoveries:?}"
    );
}

/// How many firings node `label` sent.
pub fn firings_sent(name: &str, label: &str) -> usize {
    let message = "timer or wait timeout due; sending its firing";
    Log::global().lines(name, label, message).len()
}

/// The state directory of a node.
pub fn state_dir() -> TempDir {
    tempfile::tempdir().expect("a state directory")
}

/// Moves `clock` forward until its wall-clock time is `at_ms`.
///
/// # Panics
///
/// If the clock is already past `at_ms`.
pub fn advance_to(clock: &ManualClock, at_ms: i64) {
    let now = clock.now().as_millis();
    assert!(at_ms >= now, "the clock is past {at_ms}: {now}");
    clock.advance(Duration::from_millis((at_ms - now) as u64));
}

// ---- Passivation -----------------------------------------------------------

/// The value of every gauge and counter `metric` of agent type `name`, with
/// the value of its `reason` label.
///
/// [`Snapshotter::snapshot`] resets what it reads, so a second reading of a
/// gauge nobody set in between would be 0. The values read are put back, on
/// the test's thread, the only one that records: nothing comes between.
/// Histograms are lost.
fn values(snapshotter: &Snapshotter, metric: &str, name: &str) -> Vec<(Option<String>, u64)> {
    static METADATA: Metadata<'static> = Metadata::new(module_path!(), Level::INFO, None);
    let label = |key: &Key, label: &str| {
        let mut labels = key.labels();
        labels
            .find(|l| l.key() == label)
            .map(|l| l.value().to_owned())
    };
    let mut found = Vec::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let key = key.key();
        let value = match value {
            DebugValue::Counter(n) => {
                metrics::with_recorder(|r| r.register_counter(key, &METADATA).increment(n));
                n
            }
            DebugValue::Gauge(v) => {
                metrics::with_recorder(|r| r.register_gauge(key, &METADATA).set(v.into_inner()));
                v.into_inner() as u64
            }
            DebugValue::Histogram(_) => continue,
        };
        if key.name() == metric && label(key, "agent_type").as_deref() == Some(name) {
            found.push((label(key, "reason"), value));
        }
    }
    found
}

/// How many agents of type `name` are in memory, on all its nodes in this
/// test: the gauge `truso_resident_agents`, 0 if it was never set. The
/// test's thread must record into the snapshotter's recorder.
pub fn resident(snapshotter: &Snapshotter, name: &str) -> u64 {
    let found = values(snapshotter, "truso_resident_agents", name);
    found.iter().map(|(_, n)| n).sum()
}

/// Waits until exactly `n` agents of type `name` are in memory
/// ([`resident`]).
pub async fn resident_until(snapshotter: &Snapshotter, name: &str, n: u64) {
    let reached = timeout(T, async {
        while resident(snapshotter, name) != n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    if reached.await.is_err() {
        let now = resident(snapshotter, name);
        panic!("{now} agents of {name} are in memory, not {n}");
    }
}

/// How many times an agent of type `name` left memory for `reason`: the
/// counter `truso_passivated_total`.
pub fn passivated(snapshotter: &Snapshotter, name: &str, reason: &str) -> u64 {
    let found = values(snapshotter, "truso_passivated_total", name);
    let of = found.iter().filter(|(r, _)| r.as_deref() == Some(reason));
    of.map(|(_, n)| n).sum()
}

/// How many times an agent of type `name` was read back into memory from
/// the local store: the counter `truso_activated_total`.
pub fn activated(snapshotter: &Snapshotter, name: &str) -> u64 {
    let found = values(snapshotter, "truso_activated_total", name);
    found.iter().map(|(_, n)| n).sum()
}

/// Moves `clock` two minutes, past the idle limit of [`IDLE`], and waits
/// until no agent of type `name` is in memory. First waits until one is, so
/// the gauge's 0 is an eviction and not a node that has not begun.
///
/// A test sees an input committed before the node has it in memory. If the
/// clock moves in between, the agent counts as used after the move and stays;
/// the clock is then moved again.
pub async fn evict_idle(snapshotter: &Snapshotter, name: &str, clock: &ManualClock) {
    let before = passivated(snapshotter, name, "idle");
    let evicted = timeout(T, async {
        while resident(snapshotter, name) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        loop {
            clock.advance(Duration::from_secs(120));
            let gone = resident_until(snapshotter, name, 0);
            if timeout(QUIET, gone).await.is_ok() {
                return;
            }
        }
    });
    evicted.await.expect("the agents were not evicted");
    assert!(
        passivated(snapshotter, name, "idle") > before,
        "no agent of {name} was evicted as idle"
    );
}

// ---- Journal and cell ------------------------------------------------------

/// Every journal record of `agent`, of agent type `name` with `partitions`
/// partitions, in seq order.
pub async fn journal_of(
    storage: &Arc<dyn Storage>,
    name: &str,
    partitions: i32,
    agent: &str,
) -> Vec<Envelope> {
    let p = partition_for(agent, partitions);
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    let mut of: Vec<Envelope> = records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == agent)
        .collect();
    of.sort_by_key(|env| env.seq);
    of
}

/// Waits until the journal of `agent` ([`journal_of`]) satisfies `done`;
/// returns it then.
pub async fn journal_of_until(
    storage: &Arc<dyn Storage>,
    name: &str,
    partitions: i32,
    agent: &str,
    done: impl Fn(&[Envelope]) -> bool,
) -> Vec<Envelope> {
    timeout(T, async {
        loop {
            let records = journal_of(storage, name, partitions, agent).await;
            if done(&records) {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the journal did not reach the expected state")
}

/// Whether `records` hold at least `n` of `kind`.
pub fn has(kind: Kind, n: usize) -> impl Fn(&[Envelope]) -> bool {
    move |records| of_kind(records, kind).len() >= n
}

/// The records of `kind` in `records`, in order.
pub fn of_kind(records: &[Envelope], kind: Kind) -> Vec<&Envelope> {
    records.iter().filter(|e| e.kind() == kind).collect()
}

/// The records of `records` caused by the same input as `env`, in order.
pub fn input_of<'a>(records: &'a [Envelope], env: &Envelope) -> Vec<&'a Envelope> {
    records.iter().filter(|e| e.cause == env.cause).collect()
}

/// The kinds of `records`, in order.
pub fn kinds(records: &[&Envelope]) -> Vec<Kind> {
    records.iter().map(|e| e.kind()).collect()
}

/// Asserts that the record of `records` caused by the same input as `env`
/// is `env` alone: a lone `InputRejected` of `reason`.
pub fn assert_lone_rejection(records: &[Envelope], env: &Envelope, reason: &str) {
    let input = input_of(records, env);
    assert_eq!(kinds(&input), [Kind::InputRejected], "seq {}", env.seq);
    assert_eq!(env.reason.as_deref(), Some(reason), "seq {}", env.seq);
}

/// The payload of a plaintext record, decoded as JSON.
pub fn json(env: &Envelope) -> Value {
    serde_json::from_slice(&env.payload).expect("a plaintext JSON payload")
}

/// The `due` of a plaintext `TimerScheduled`, `TimerFired` or `WaitOpened`
/// record.
pub fn due(env: &Envelope) -> i64 {
    json(env)["due"].as_i64().expect("a due time")
}

/// The cell folded from an agent's whole journal, `records`.
pub fn fold<A: Agent>(records: &[Envelope]) -> AgentCell<A> {
    let mut cell = AgentCell::default();
    for env in records {
        apply_journal(&mut cell, env).unwrap();
    }
    cell
}

/// The committed snapshot of `agent`, of agent type `name` with
/// `partitions` partitions.
pub async fn snapshot_of(
    storage: &Arc<dyn Storage>,
    name: &str,
    partitions: i32,
    agent: &str,
) -> SnapshotRecord {
    let p = partition_for(agent, partitions);
    timeout(T, storage.snapshots().load(name, p))
        .await
        .expect("the snapshot load did not end")
        .unwrap()
        .snapshots
        .into_iter()
        .find_map(|(id, record)| (id == agent).then_some(record))
        .unwrap_or_else(|| panic!("no snapshot of {agent}"))
}

/// The cell in the plaintext snapshot `record` of `agent`, opened as
/// recovery opens it.
pub fn cell_in<A: Agent>(agent: &str, record: SnapshotRecord) -> AgentCell<A> {
    truso_runtime::golden::restore::<A>(&AgentId::from(agent), record)
        .expect("the snapshot opens")
        .expect("the snapshot is at the node's schema version")
}
