//! The local state store, on the storage of `TRUSO_TEST_STORAGE`: a restart
//! replays only the journal tail, a store one transaction behind catches up,
//! and a store that does not match the journal is wiped and rebuilt.
//!
//! The stores are `MemoryStore`s shared through [`Stores`], so they survive a
//! node restart within the test process.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use counter::{Cmd, Counter, Output};
use echo_llm::EchoLlm;
use serde_json::json;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use truso_core::{Agent, AgentCell, Kind, LlmOutput, LlmRequest, apply_journal};
use truso_effects::{FakeLlm, LlmError, LlmProvider};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_state::{Entry, MemoryStore, StateError, StateStore, WriteOp};
use truso_storage::{Storage, partition_for};
use truso_testkit::{CommandClient, JournalChecker, StorageFixture};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// A new storage instance for one node, as each node process of a real
/// cluster has its own clients; clients and readers of a test share the one
/// from its setup.
///
/// # Panics
///
/// If the fixture is not started yet (every test's setup starts it).
fn node_storage() -> Arc<dyn Storage> {
    STORAGE.get().expect("the fixture is started").storage()
}

/// Partition count of every agent type in these tests.
const PARTITIONS: i32 = 4;
/// Upper bound on any wait for the node or the broker.
const T: Duration = Duration::from_secs(60);

/// Sets up the agent type's storage, so commands sent before the node starts
/// do not set it up with a default layout.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

/// The partition stores of one agent type, shared by every node of a test
/// so they survive a restart, with a switch that makes the next write fail.
#[derive(Clone, Default)]
struct Stores {
    by_partition: Arc<Mutex<HashMap<i32, Arc<Mutex<MemoryStore>>>>>,
    fail_next_write: Arc<AtomicBool>,
}

impl Stores {
    /// The store of partition `p`, created empty on first use.
    fn of(&self, p: i32) -> Arc<Mutex<MemoryStore>> {
        let mut map = self.by_partition.lock().unwrap();
        Arc::clone(map.entry(p).or_default())
    }

    fn get(&self, p: i32, key: &[u8]) -> Option<Vec<u8>> {
        self.of(p).lock().unwrap().get(key).unwrap()
    }

    fn put(&self, p: i32, key: &[u8], value: &[u8]) {
        let op = WriteOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        self.of(p).lock().unwrap().write(vec![op]).unwrap();
    }

    fn scan(&self, p: i32, prefix: &[u8]) -> Vec<Entry> {
        self.of(p).lock().unwrap().scan_prefix(prefix).unwrap()
    }
}

/// A handle on one of the [`Stores`].
struct SharedStore {
    store: Arc<Mutex<MemoryStore>>,
    fail_next_write: Arc<AtomicBool>,
}

impl StateStore for SharedStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
        self.store.lock().unwrap().get(key)
    }

    fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
        if self.fail_next_write.swap(false, Ordering::SeqCst) {
            return Err(StateError::Backend("injected write failure".into()));
        }
        self.store.lock().unwrap().write(batch)
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
        self.store.lock().unwrap().scan_prefix(prefix)
    }

    fn scan_range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<Entry>, StateError> {
        self.store.lock().unwrap().scan_range(start, end, limit)
    }

    fn clear(&mut self) -> Result<(), StateError> {
        self.store.lock().unwrap().clear()
    }
}

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// Starts node `node_id` running the counter as agent type `name`, with `stores`.
fn start(storage: Arc<dyn Storage>, name: &str, node_id: &str, stores: &Stores) -> Running {
    start_agent::<Counter>(storage, name, node_id, stores, None)
}

/// Starts node `node_id` running agent `A` as agent type `name`, with
/// `stores` and, if given, `llm`.
fn start_agent<A: Agent>(
    storage: Arc<dyn Storage>,
    name: &str,
    node_id: &str,
    stores: &Stores,
    llm: Option<Arc<dyn LlmProvider>>,
) -> Running {
    Log::global();
    let stores = stores.clone();
    let mut builder = Node::builder()
        .storage(storage)
        .node_id(node_id)
        .register::<A>(AgentOptions::new(PARTITIONS).name(name))
        .store_factory(move |_agent_type, p| {
            Ok(Box::new(SharedStore {
                store: stores.of(p),
                fail_next_write: Arc::clone(&stores.fail_next_write),
            }))
        });
    if let Some(llm) = llm {
        builder = builder.llm(llm);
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

/// Value of the agent's output with the highest seq.
fn last_value(outs: &[(String, u64, Output)], agent: &str) -> i64 {
    outs.iter()
        .filter(|(a, _, _)| a == agent)
        .max_by_key(|(_, seq, _)| *seq)
        .map(|(_, _, o)| o.value)
        .unwrap_or_else(|| panic!("no output for {agent}"))
}

fn add_one() -> Cmd {
    Cmd::Add { amount: 1 }
}

/// An agent id whose commands go to partition `p`.
fn agent_in(p: i32) -> String {
    (0..)
        .map(|n| format!("agent-{n}"))
        .find(|a| partition_for(a, PARTITIONS) == p)
        .unwrap()
}

/// The `partition recovered` and `store wiped` log lines of one node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Recovery {
    replayed: u64,
    wiped: bool,
    /// A `store wiped` line was logged for the partition.
    wipe_logged: bool,
}

type Key = (String, String, i64);

/// Captures the runtime's `partition recovered` and `store wiped` lines,
/// keyed by (agent type, node id, partition).
#[derive(Clone, Default)]
struct Log(Arc<Mutex<BTreeMap<Key, Recovery>>>);

impl Log {
    /// The process-wide instance, installed as the global subscriber's only layer.
    fn global() -> &'static Log {
        static GLOBAL: OnceLock<Log> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let log = Log::default();
            let subscriber = tracing_subscriber::registry().with(log.clone());
            tracing::subscriber::set_global_default(subscriber).expect("set global subscriber");
            log
        })
    }

    /// Waits until node `node_id` recovered every partition of `name`, and
    /// returns its recoveries by partition.
    async fn recovered(name: &str, node_id: &str) -> BTreeMap<i32, Recovery> {
        let read = || {
            let map = Log::global().0.lock().unwrap();
            map.iter()
                .filter(|((a, n, _), _)| a == name && n == node_id)
                .map(|((_, _, p), r)| (*p as i32, r.clone()))
                .collect::<BTreeMap<_, _>>()
        };
        let waited = timeout(T, async {
            loop {
                let recovered = read();
                if recovered.len() == PARTITIONS as usize {
                    return recovered;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        waited.unwrap_or_else(|_| panic!("{node_id} did not recover every partition"))
    }
}

/// The fields of one log line that [`Log`] reads.
#[derive(Default)]
struct LogLine {
    message: String,
    node_id: Option<String>,
    agent_type: Option<String>,
    partition: Option<i64>,
    replayed: Option<u64>,
    wiped: Option<bool>,
}

impl Visit for LogLine {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "node_id" => self.node_id = Some(value.to_owned()),
            "agent_type" => self.agent_type = Some(value.to_owned()),
            _ => {}
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "partition" {
            self.partition = Some(value);
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "replayed" {
            self.replayed = Some(value);
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "wiped" {
            self.wiped = Some(value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Log {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut line = LogLine::default();
        event.record(&mut line);
        let recovered = line.message == "partition recovered";
        if !recovered && line.message != "store wiped" {
            return;
        }
        let (Some(node), Some(agent_type), Some(p)) =
            (line.node_id, line.agent_type, line.partition)
        else {
            panic!("{} without node_id, agent_type and partition", line.message);
        };
        let mut map = self.0.lock().unwrap();
        let entry = map.entry((agent_type, node, p)).or_default();
        if recovered {
            entry.replayed = line.replayed.expect("partition recovered without replayed");
            entry.wiped = line.wiped.expect("partition recovered without wiped");
        } else {
            entry.wipe_logged = true;
        }
    }
}

/// Asserts that the store of partition `p` of counter agents holds what a
/// full replay of the journal gives.
async fn assert_store_matches_journal(
    stores: &Stores,
    storage: &Arc<dyn Storage>,
    name: &str,
    p: i32,
) {
    assert_agent_store_matches_journal::<Counter>(stores, storage, name, p).await;
}

/// Asserts that the store of partition `p` of agents `A` holds what a full
/// replay of the journal gives: every agent's cell, an index entry for every
/// journal record with its offset, the next offset to apply and the last
/// record applied.
async fn assert_agent_store_matches_journal<A: Agent>(
    stores: &Stores,
    storage: &Arc<dyn Storage>,
    name: &str,
    p: i32,
) {
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    let mut cells: BTreeMap<String, AgentCell<A>> = BTreeMap::new();
    let mut index = BTreeMap::new();
    for (offset, env) in &records {
        apply_journal(cells.entry(env.agent_id.clone()).or_default(), env).unwrap();
        let key = format!("i/{}/{:020}", env.agent_id, env.seq);
        index.insert(key.into_bytes(), offset.to_be_bytes().to_vec());
    }
    let expected_cells: BTreeMap<Vec<u8>, serde_json::Value> = cells
        .iter()
        .map(|(agent, cell)| {
            let value = json!({
                "state": cell.state,
                "next_seq": cell.next_seq,
                "pending_calls": cell.pending_calls,
                "unknown_calls": cell.unknown_calls,
                "erased": cell.erased,
            });
            (format!("c/{agent}").into_bytes(), value)
        })
        .collect();
    let stored_cells: BTreeMap<Vec<u8>, serde_json::Value> = stores
        .scan(p, b"c/")
        .into_iter()
        .map(|(k, v)| (k, serde_json::from_slice(&v).unwrap()))
        .collect();
    assert_eq!(stored_cells, expected_cells, "cells of partition {p}");
    let stored_index: BTreeMap<_, _> = stores.scan(p, b"i/").into_iter().collect();
    assert_eq!(stored_index, index, "index of partition {p}");
    let applied = records.last().map_or(0, |(o, _)| o + 1);
    assert_eq!(
        stores.get(p, b"m/applied"),
        Some(applied.to_be_bytes().to_vec()),
        "applied offset of partition {p}"
    );
    let last = records
        .last()
        .map(|(o, env)| json!({ "offset": o, "agent_id": env.agent_id, "seq": env.seq }));
    let stored_last = stores
        .get(p, b"m/last")
        .map(|v| serde_json::from_slice::<serde_json::Value>(&v).unwrap());
    assert_eq!(stored_last, last, "last applied record of partition {p}");
}

async fn assert_every_store_matches_journal(
    stores: &Stores,
    storage: &Arc<dyn Storage>,
    name: &str,
) {
    for p in 0..PARTITIONS {
        assert_store_matches_journal(stores, storage, name, p).await;
    }
}

async fn journal_len(storage: &Arc<dyn Storage>, name: &str, p: i32) -> u64 {
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    records.len() as u64
}

#[tokio::test]
async fn restart_with_store_replays_only_the_tail() {
    let (storage, name, client) = setup("store-tail").await;
    let stores = Stores::default();
    let agents: Vec<String> = (0..5).map(|n| format!("acct-{n}")).collect();

    let node = start(node_storage(), &name, "n1", &stores);
    for _ in 0..10 {
        for a in &agents {
            client.send_json(a, &add_one()).await;
        }
    }
    assert_eq!(client.outputs::<Output>(50, T).await.len(), 50);
    stop(node).await;
    assert_every_store_matches_journal(&stores, &storage, &name).await;

    let node = start(node_storage(), &name, "n2", &stores);
    let recovered = Log::recovered(&name, "n2").await;
    for (p, r) in &recovered {
        assert_eq!(r, &Recovery::default(), "recovery of partition {p}");
    }
    client.send_json(&agents[0], &add_one()).await;
    let outs = client.outputs::<Output>(51, T).await;
    assert_eq!(outs.len(), 51);
    assert_eq!(last_value(&outs, &agents[0]), 11);
    for a in &agents[1..] {
        assert_eq!(last_value(&outs, a), 10);
    }
    stop(node).await;
    assert_every_store_matches_journal(&stores, &storage, &name).await;
}

#[tokio::test]
async fn store_behind_by_one_transaction_catches_up() {
    let (storage, name, client) = setup("store-behind").await;
    let stores = Stores::default();
    let agent = "acct-1";
    let p = partition_for(agent, PARTITIONS);

    let node = start(node_storage(), &name, "n1", &stores);
    for _ in 0..9 {
        client.send_json(agent, &add_one()).await;
    }
    assert_eq!(client.outputs::<Output>(9, T).await.len(), 9);
    let before = journal_len(&storage, &name, p).await;

    // The tenth command commits, then its store write fails: the node stops.
    stores.fail_next_write.store(true, Ordering::SeqCst);
    client.send_json(agent, &add_one()).await;
    let result = timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap();
    assert!(
        matches!(&result, Err(RuntimeError::State { agent_type, partition, .. })
            if *agent_type == name && *partition == p),
        "{result:?}"
    );
    let txn_records = journal_len(&storage, &name, p).await - before;
    assert!(txn_records > 0);

    // The restart replays exactly that transaction's records.
    let node = start(node_storage(), &name, "n2", &stores);
    let recovered = Log::recovered(&name, "n2").await;
    for (q, r) in &recovered {
        let replayed = if *q == p { txn_records } else { 0 };
        let expected = Recovery {
            replayed,
            ..Recovery::default()
        };
        assert_eq!(r, &expected, "recovery of partition {q}");
    }
    assert_every_store_matches_journal(&stores, &storage, &name).await;

    client.send_json(agent, &add_one()).await;
    let outs = client.outputs::<Output>(11, T).await;
    assert_eq!(outs.len(), 11);
    assert_eq!(last_value(&outs, agent), 11);
    stop(node).await;
    assert_every_store_matches_journal(&stores, &storage, &name).await;
}

#[tokio::test]
async fn foreign_store_is_wiped() {
    let (storage, name, client) = setup("store-foreign").await;
    let stores = Stores::default();
    let (p, q) = (0, 1);
    let (a, b) = (agent_in(p), agent_in(q));

    let node = start(node_storage(), &name, "n1", &stores);
    for _ in 0..5 {
        client.send_json(&a, &add_one()).await;
        client.send_json(&b, &add_one()).await;
    }
    assert_eq!(client.outputs::<Output>(10, T).await.len(), 10);
    stop(node).await;

    // Restarts with partition p's store tampered with; the expected value of
    // agent `a` after one more command, and the outputs expected in all.
    type Tamper = Box<dyn Fn(&Stores)>;
    let tampers: [(&str, Tamper, i64, usize); 2] = [
        (
            "n2",
            Box::new(move |s: &Stores| {
                let end = s.get(p, b"m/applied").map_or(0, |v| {
                    i64::from_be_bytes(v.try_into().expect("8-byte applied offset"))
                });
                s.put(p, b"m/applied", &(end + 100).to_be_bytes());
            }),
            6,
            11,
        ),
        (
            "n3",
            Box::new(move |s: &Stores| {
                let other = s.get(q, b"m/identity").expect("identity of partition q");
                s.put(p, b"m/identity", &other);
            }),
            7,
            12,
        ),
    ];
    for (node_id, tamper, value, total) in tampers {
        tamper(&stores);
        let journal = journal_len(&storage, &name, p).await;
        let node = start(node_storage(), &name, node_id, &stores);
        let recovered = Log::recovered(&name, node_id).await;
        let wiped: BTreeSet<i32> = recovered
            .iter()
            .filter(|(_, r)| r.wiped)
            .map(|(q, _)| *q)
            .collect();
        assert_eq!(wiped, BTreeSet::from([p]), "{node_id}: wiped partitions");
        let expected = Recovery {
            replayed: journal,
            wiped: true,
            wipe_logged: true,
        };
        assert_eq!(
            recovered[&p], expected,
            "{node_id}: recovery of partition {p}"
        );
        client.send_json(&a, &add_one()).await;
        let outs = client.outputs::<Output>(total, T).await;
        assert_eq!(outs.len(), total);
        assert_eq!(last_value(&outs, &a), value, "{node_id}");
        assert_eq!(last_value(&outs, &b), 5, "{node_id}");
        stop(node).await;
        assert_every_store_matches_journal(&stores, &storage, &name).await;
    }
}

#[tokio::test]
async fn store_of_a_recreated_journal_is_wiped() {
    let (storage, name, client) = setup("store-recreated").await;
    let stores = Stores::default();
    let p = 2;
    let a = agent_in(p);

    let node = start(node_storage(), &name, "n1", &stores);
    for _ in 0..5 {
        client.send_json(&a, &add_one()).await;
    }
    assert_eq!(client.outputs::<Output>(5, T).await.len(), 5);
    stop(node).await;

    // As if the journal topic had been deleted and recreated with other
    // records: `m/applied` is still within the journal, but the record the
    // store names as its last applied one is not at that offset.
    let last: serde_json::Value =
        serde_json::from_slice(&stores.get(p, b"m/last").unwrap()).unwrap();
    let foreign = json!({ "offset": last["offset"], "agent_id": "ghost", "seq": last["seq"] });
    stores.put(p, b"m/last", &serde_json::to_vec(&foreign).unwrap());

    let journal = journal_len(&storage, &name, p).await;
    let node = start(node_storage(), &name, "n2", &stores);
    let recovered = Log::recovered(&name, "n2").await;
    for (q, r) in &recovered {
        let expected = if *q == p {
            Recovery {
                replayed: journal,
                wiped: true,
                wipe_logged: true,
            }
        } else {
            Recovery::default()
        };
        assert_eq!(r, &expected, "recovery of partition {q}");
    }
    client.send_json(&a, &add_one()).await;
    let outs = client.outputs::<Output>(6, T).await;
    assert_eq!(outs.len(), 6);
    assert_eq!(last_value(&outs, &a), 6);
    stop(node).await;
    assert_every_store_matches_journal(&stores, &storage, &name).await;
}

/// A provider whose calls never complete; counts the calls it starts.
#[derive(Default)]
struct Stalled {
    started: AtomicU32,
}

impl LlmProvider for Stalled {
    fn complete<'a>(
        &'a self,
        _req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        self.started.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn pending_calls_restored_from_the_store_are_dispatched_once() {
    let (storage, name, client) = setup("store-pending").await;
    let stores = Stores::default();
    let agents: Vec<String> = (0..4).map(|n| format!("chat-{n}")).collect();
    let ask = |text: &str| echo_llm::Cmd::Ask { text: text.into() };

    let stalled = Arc::new(Stalled::default());
    let node = start_agent::<EchoLlm>(node_storage(), &name, "n1", &stores, Some(stalled.clone()));
    for a in &agents {
        client.send_json(a, &ask(a)).await;
    }
    let waited = timeout(T, async {
        while stalled.started.load(Ordering::SeqCst) < agents.len() as u32 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "the LLM calls were never started");
    stop(node).await;
    // The stores hold every call as pending.
    let pending: usize = (0..PARTITIONS)
        .flat_map(|p| stores.scan(p, b"c/"))
        .map(|(_, v)| {
            let cell: serde_json::Value = serde_json::from_slice(&v).unwrap();
            cell["pending_calls"].as_object().unwrap().len()
        })
        .sum();
    assert_eq!(pending, agents.len());
    for p in 0..PARTITIONS {
        assert_agent_store_matches_journal::<EchoLlm>(&stores, &storage, &name, p).await;
    }

    // The restart reads nothing from the journal: the calls come from the store.
    let llm = Arc::new(FakeLlm::new());
    let node = start_agent::<EchoLlm>(node_storage(), &name, "n2", &stores, Some(llm.clone()));
    let recovered = Log::recovered(&name, "n2").await;
    for (p, r) in &recovered {
        assert_eq!(r, &Recovery::default(), "recovery of partition {p}");
    }
    let outs = client.outputs::<echo_llm::Output>(agents.len(), T).await;
    assert_eq!(outs.len(), agents.len());
    stop(node).await;
    assert_eq!(llm.calls(), agents.len() as u64);

    // Every intent has exactly one result.
    let mut intents = BTreeMap::new();
    for p in 0..PARTITIONS {
        let records = storage.reader().read_partition(&name, p, 0).await.unwrap();
        for (_, env) in records {
            let call = env.call_id.clone().unwrap_or_default();
            match env.kind() {
                Kind::LlmIntent => *intents.entry(call).or_insert(0) += 0,
                Kind::LlmResult => *intents.entry(call).or_insert(0) += 1,
                _ => {}
            }
        }
    }
    assert_eq!(intents.len(), agents.len(), "{intents:?}");
    assert!(intents.values().all(|n| *n == 1), "{intents:?}");
    JournalChecker::check(storage.as_ref(), &name, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
    for p in 0..PARTITIONS {
        assert_agent_store_matches_journal::<EchoLlm>(&stores, &storage, &name, p).await;
    }
}
