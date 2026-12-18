//! Several nodes sharing an agent type, in one process, on the storage of
//! `TRUSO_TEST_STORAGE`: partitions spread and move as nodes join and leave, and a
//! node that loses a partition cancels the partition's running LLM calls, the
//! cluster topic maps each partition to its node, a node opens the
//! partitions of one assignment at once, and an encrypted type keeps one key
//! per agent across a rebalance.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use counter::{Cmd, Counter, Output};
use echo_llm::EchoLlm;
use tokio::sync::{OnceCell, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use truso_core::{Agent, Kind, LlmOutput, LlmRequest};
use truso_effects::{FakeLlm, LlmError, LlmProvider};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_state::{MemoryStore, StateError, StateStore};
use truso_storage::{Storage, headers, partition_for};
use truso_testkit::{AgentHarness, CommandClient, JournalChecker, StorageFixture};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// On Kafka, the group session timeout: the broker's minimum.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(6);

/// A new storage instance for one node, with the [`LIVENESS_TIMEOUT`], as
/// each node process of a real cluster has its own clients; clients and
/// readers of a test share the one from its setup.
///
/// # Panics
///
/// If the fixture is not started yet (every test's setup starts it).
fn node_storage() -> Arc<dyn Storage> {
    STORAGE
        .get()
        .expect("the fixture is started")
        .storage_with_liveness_timeout(LIVENESS_TIMEOUT)
}

/// Partition count of every agent type in these tests.
const PARTITIONS: i32 = 12;
/// Counter agents in the join-and-leave test.
const AGENTS: usize = 60;
/// Commands sent in each phase of the join-and-leave test.
const PHASE: usize = 120;
/// Upper bound on any wait for the nodes or the broker. Rebalances wait for
/// every member to rejoin, and a member that left is noticed within the
/// session timeout.
const T: Duration = Duration::from_secs(120);

/// Sets up the agent type's storage and returns it, with a 6 s liveness
/// timeout (on Kafka, the group session timeout: the broker's minimum), and
/// the agent type's name.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    let f = fixture().await;
    let storage = f.storage_with_liveness_timeout(LIVENESS_TIMEOUT);
    let name = f.unique_name(prefix);
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

impl Running {
    /// Asks the node to stop, without waiting for it.
    fn request_stop(self) -> JoinHandle<Result<(), RuntimeError>> {
        self.stop.send(()).unwrap();
        self.handle
    }
}

/// Starts node `node_id` running agent `A` as agent type `name`.
fn start<A: Agent>(
    storage: Arc<dyn Storage>,
    name: &str,
    node_id: &str,
    llm: Option<Arc<dyn LlmProvider>>,
) -> Running {
    let mut builder = Node::builder()
        .storage(storage)
        .node_id(node_id)
        .register::<A>(AgentOptions::new(PARTITIONS).name(name));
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

async fn stopped(handle: JoinHandle<Result<(), RuntimeError>>) {
    timeout(T, handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

/// Waits until `done` holds, checking every 100 ms, for at most [`T`].
async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let waited = timeout(T, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "timed out waiting until {what}");
}

/// The partitions recovered per (agent type, node id).
type RecoveredBy = BTreeMap<(String, String), BTreeSet<i64>>;

/// The partitions each node recovered, per agent type, read from the
/// runtime's `partition recovered` log lines and their `node_id`,
/// `agent_type` and `partition` fields.
#[derive(Clone, Default)]
struct Recoveries(Arc<Mutex<RecoveredBy>>);

impl Recoveries {
    /// The process-wide instance, installed as the global subscriber's only layer.
    fn global() -> &'static Recoveries {
        static GLOBAL: OnceLock<Recoveries> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let recoveries = Recoveries::default();
            let subscriber = tracing_subscriber::registry().with(recoveries.clone());
            tracing::subscriber::set_global_default(subscriber).expect("set global subscriber");
            recoveries
        })
    }

    /// Partitions of agent type `name` recovered by node `node_id` so far.
    fn of(&self, name: &str, node_id: &str) -> BTreeSet<i64> {
        let map = self.0.lock().unwrap();
        map.get(&(name.to_owned(), node_id.to_owned()))
            .cloned()
            .unwrap_or_default()
    }
}

/// The fields of one log line that [`Recoveries`] reads.
#[derive(Default)]
struct LogLine {
    message: String,
    node_id: Option<String>,
    agent_type: Option<String>,
    partition: Option<i64>,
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

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Recoveries {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut line = LogLine::default();
        event.record(&mut line);
        if line.message != "partition recovered" {
            return;
        }
        let (Some(node), Some(agent_type), Some(p)) =
            (line.node_id, line.agent_type, line.partition)
        else {
            panic!("partition recovered without node_id, agent_type and partition");
        };
        let mut map = self.0.lock().unwrap();
        map.entry((agent_type, node)).or_default().insert(p);
    }
}

/// Sends commands `from..from + PHASE`: command `n` adds `n % 7 + 1` to
/// agent `n % AGENTS`, and is applied to that agent's reference harness too.
async fn send_phase(
    client: &CommandClient,
    reference: &mut BTreeMap<String, AgentHarness<Counter>>,
    from: usize,
) {
    for n in from..from + PHASE {
        let agent = format!("acct-{}", n % AGENTS);
        let cmd = Cmd::Add {
            amount: (n % 7) as i64 + 1,
        };
        client.send_json(&agent, &cmd).await;
        reference
            .entry(agent.clone())
            .or_insert_with(|| AgentHarness::new(&agent))
            .send(cmd);
    }
}

/// Asserts that `expected` outputs arrive.
async fn assert_outputs(client: &CommandClient, expected: usize) {
    let outs = client.outputs::<Output>(expected, T).await;
    assert_eq!(outs.len(), expected, "outputs missing");
}

#[tokio::test]
async fn partitions_spread_and_move_on_join_and_leave() {
    let recoveries = Recoveries::global();
    let (storage, name, client) = setup("cluster-move").await;
    let mut reference = BTreeMap::new();

    // Node 1 alone owns every partition.
    let node1 = start::<Counter>(node_storage(), &name, "node-1", None);
    send_phase(&client, &mut reference, 0).await;
    assert_outputs(&client, PHASE).await;
    assert_eq!(recoveries.of(&name, "node-1").len(), PARTITIONS as usize);

    // Nodes 2 and 3 join while commands arrive: each takes partitions over.
    let node2 = start::<Counter>(node_storage(), &name, "node-2", None);
    let node3 = start::<Counter>(node_storage(), &name, "node-3", None);
    send_phase(&client, &mut reference, PHASE).await;
    assert_outputs(&client, 2 * PHASE).await;
    wait_until("nodes 2 and 3 own partitions", || {
        !recoveries.of(&name, "node-2").is_empty() && !recoveries.of(&name, "node-3").is_empty()
    })
    .await;

    // Node 1 leaves while commands arrive: its partitions move to nodes 2 and 3.
    let node1 = node1.request_stop();
    send_phase(&client, &mut reference, 2 * PHASE).await;
    stopped(node1).await;
    assert_outputs(&client, 3 * PHASE).await;
    wait_until("nodes 2 and 3 have taken over every partition", || {
        let taken: BTreeSet<i64> = recoveries
            .of(&name, "node-2")
            .union(&recoveries.of(&name, "node-3"))
            .copied()
            .collect();
        taken.len() == PARTITIONS as usize
    })
    .await;

    stopped(node2.request_stop()).await;
    stopped(node3.request_stop()).await;

    JournalChecker::check(storage.as_ref(), &name, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
    // Read to the end: no command is lost or processed twice, and every
    // counter ends where a single node would have left it.
    let mut last: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    let mut count = 0;
    for p in 0..PARTITIONS {
        for o in storage.reader().read_outputs(&name, p).await.unwrap() {
            let out: Output = serde_json::from_slice(&o.payload).unwrap();
            count += 1;
            let entry = last.entry(o.agent_id).or_insert((0, 0));
            if o.seq > entry.0 {
                *entry = (o.seq, out.value);
            }
        }
    }
    assert_eq!(count, 3 * PHASE);
    let finals: BTreeMap<String, i64> = last.into_iter().map(|(a, (_, v))| (a, v)).collect();
    let expected: BTreeMap<String, i64> = reference
        .iter()
        .map(|(a, h)| (a.clone(), h.state().value))
        .collect();
    assert_eq!(finals.len(), AGENTS);
    assert_eq!(finals, expected);
}

/// An LLM whose calls wait until a shared gate opens, then answer as
/// [`FakeLlm`] does (`"echo: <text>"`). Counts the calls it has running; a
/// call stops running when it answers or is dropped (cancelled).
struct GatedLlm {
    gate: watch::Receiver<bool>,
    running: Arc<AtomicU32>,
}

impl GatedLlm {
    fn new(gate: &watch::Sender<bool>) -> Arc<GatedLlm> {
        Arc::new(GatedLlm {
            gate: gate.subscribe(),
            running: Arc::default(),
        })
    }

    fn running(&self) -> u32 {
        self.running.load(Ordering::SeqCst)
    }
}

/// Counts one running call of a [`GatedLlm`] until dropped.
struct RunningCall(Arc<AtomicU32>);

impl Drop for RunningCall {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl LlmProvider for GatedLlm {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        self.running.fetch_add(1, Ordering::SeqCst);
        let call = RunningCall(Arc::clone(&self.running));
        let mut gate = self.gate.clone();
        Box::pin(async move {
            let _call = call;
            gate.wait_for(|open| *open)
                .await
                .map_err(|_| LlmError::Permanent("gate dropped".into()))?;
            FakeLlm::new().complete(req).await
        })
    }
}

#[tokio::test]
async fn revoked_partition_cancels_its_llm_calls() {
    const CALLS: u32 = 24;
    let (storage, name, client) = setup("cluster-cancel").await;
    let (gate, _) = watch::channel(false);
    let (llm1, llm2) = (GatedLlm::new(&gate), GatedLlm::new(&gate));

    // Node 1 owns every partition and starts every call; none can finish.
    let node1 = start::<EchoLlm>(node_storage(), &name, "node-1", Some(llm1.clone()));
    for i in 0..CALLS {
        let ask = echo_llm::Cmd::Ask {
            text: format!("q{i}"),
        };
        client.send_json(&format!("chat-{i}"), &ask).await;
    }
    wait_until("node 1 runs every call", || llm1.running() == CALLS).await;

    // Node 2 joins and takes partitions over: node 1 cancels their calls
    // and node 2 runs them again. Without the cancellation node 1 would
    // keep all of its calls and the total would stay above CALLS.
    let node2 = start::<EchoLlm>(node_storage(), &name, "node-2", Some(llm2.clone()));
    wait_until("the moved calls run on node 2 only", || {
        llm2.running() > 0 && llm1.running() + llm2.running() == CALLS
    })
    .await;
    assert!(llm1.running() > 0, "node 1 kept no partition");

    gate.send_replace(true);
    let outs = client.outputs::<echo_llm::Output>(CALLS as usize, T).await;
    assert_eq!(outs.len(), CALLS as usize);
    stopped(node1.request_stop()).await;
    stopped(node2.request_stop()).await;

    // Exactly one result was sent per call (a cancelled call sent none) and
    // journaled once, with no duplicate to ignore.
    let mut sent: BTreeMap<String, usize> = BTreeMap::new();
    let mut journaled: BTreeMap<String, usize> = BTreeMap::new();
    let mut duplicates = 0;
    for p in 0..PARTITIONS {
        for rec in storage.reader().read_commands(&name, p).await.unwrap() {
            let rec = rec.expect("no undecodable command");
            if rec.kind == headers::KIND_LLM_RESULT {
                *sent
                    .entry(rec.call_id.expect("result call id"))
                    .or_default() += 1;
            }
        }
        for (_, env) in storage.reader().read_partition(&name, p, 0).await.unwrap() {
            match env.kind() {
                Kind::LlmResult => {
                    let call = env.call_id.clone().expect("LlmResult call id");
                    *journaled.entry(call).or_default() += 1;
                }
                Kind::DuplicateResultIgnored => duplicates += 1,
                _ => {}
            }
        }
    }
    assert_eq!(sent.len(), CALLS as usize, "{sent:?}");
    assert!(sent.values().all(|&n| n == 1), "{sent:?}");
    assert_eq!(journaled, sent);
    assert_eq!(duplicates, 0);
    JournalChecker::check(storage.as_ref(), &name, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
}

/// The owners the cluster topic holds for agent type `name`, by partition,
/// as (node id, address). The topic is shared by every test, so entries of
/// other agent types are left out.
async fn owners_of(storage: &Arc<dyn Storage>, name: &str) -> BTreeMap<i32, (String, String)> {
    storage
        .owners()
        .load()
        .await
        .unwrap()
        .into_iter()
        .filter(|((n, _), _)| n == name)
        .map(|((_, p), o)| (p, (o.node_id, o.address)))
        .collect()
}

/// Polls the cluster topic every 200 ms until `done` holds for the owners of
/// `name`, for at most `limit`; returns the owners last read.
async fn owners_until(
    storage: &Arc<dyn Storage>,
    name: &str,
    limit: Duration,
    done: impl Fn(&BTreeMap<i32, (String, String)>) -> bool,
) -> Result<BTreeMap<i32, (String, String)>, BTreeMap<i32, (String, String)>> {
    let polled = timeout(limit, async {
        loop {
            let owners = owners_of(storage, name).await;
            if done(&owners) {
                return owners;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await;
    match polled {
        Ok(owners) => Ok(owners),
        Err(_) => Err(owners_of(storage, name).await),
    }
}

/// Starts node `node_id` advertising `address`, running the counter as `name`.
fn start_advertising(
    storage: Arc<dyn Storage>,
    name: &str,
    node_id: &str,
    address: &str,
) -> Running {
    let node = Node::builder()
        .storage(storage)
        .node_id(node_id)
        .advertise(address)
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

#[tokio::test]
async fn map_lists_every_partition_after_start() {
    let (storage, name, _client) = setup("cluster-map").await;
    let ids = ["node-1", "node-2", "node-3"];
    let nodes: Vec<_> = ids
        .iter()
        .map(|id| start_advertising(node_storage(), &name, id, &format!("http://{id}:7000")))
        .collect();

    // Each node publishes its partitions as it opens them; the map settles
    // once every partition is listed and each of the three nodes owns one.
    let all_nodes_listed = |owners: &BTreeMap<i32, (String, String)>| {
        owners.len() == PARTITIONS as usize
            && ids
                .iter()
                .all(|id| owners.values().any(|(node, _)| node == id))
    };
    let owners = owners_until(&storage, &name, T, all_nodes_listed)
        .await
        .unwrap_or_else(|last| panic!("map did not list every partition and node: {last:?}"));
    assert_eq!(
        owners.keys().copied().collect::<Vec<_>>(),
        (0..PARTITIONS).collect::<Vec<_>>()
    );
    for (node, address) in owners.values() {
        assert_eq!(address, &format!("http://{node}:7000"));
    }
    for node in nodes {
        stopped(node.request_stop()).await;
    }
}

#[tokio::test]
async fn map_converges_after_a_node_stops() {
    let (storage, name, _client) = setup("cluster-converge").await;
    let node1 = start_advertising(node_storage(), &name, "node-1", "http://node-1:7000");
    let node2 = start_advertising(node_storage(), &name, "node-2", "http://node-2:7000");
    let both_listed = |owners: &BTreeMap<i32, (String, String)>| {
        owners.len() == PARTITIONS as usize
            && ["node-1", "node-2"]
                .iter()
                .all(|id| owners.values().any(|(node, _)| node == id))
    };
    owners_until(&storage, &name, T, both_listed)
        .await
        .unwrap_or_else(|last| panic!("map did not list both nodes: {last:?}"));

    // Nothing is published when node 1 leaves; node 2 overwrites the entries
    // of the partitions it takes over.
    stopped(node1.request_stop()).await;
    let only_node2 = |owners: &BTreeMap<i32, (String, String)>| {
        owners.len() == PARTITIONS as usize && owners.values().all(|(node, _)| node == "node-2")
    };
    let owners = owners_until(&storage, &name, Duration::from_secs(20), only_node2).await;
    assert!(owners.is_ok(), "stale entries stayed: {owners:?}");
    stopped(node2.request_stop()).await;
}

/// How long the first gated store open waits for the others before the
/// gate gives up. Reached only when opens run one at a time; well above the
/// time a concurrent sibling takes to reach the gate (its writer is created
/// first).
const GATE_WAIT: Duration = Duration::from_secs(20);

/// Counts the store opens of one node that are in flight at once. Each open
/// waits until `want` opens have been in flight together. If an open waits
/// [`GATE_WAIT`] in vain, the gate gives up and no later open waits, so
/// opens run one after another peak at 1 (after one wait) and concurrent
/// ones reach `want`.
#[derive(Clone, Default)]
struct OpenGate(Arc<(Mutex<GateCounts>, Condvar)>);

#[derive(Default)]
struct GateCounts {
    in_flight: usize,
    peak: usize,
    done: usize,
    gave_up: bool,
}

impl OpenGate {
    /// The store factory's body: waits at the gate, then opens an in-memory store.
    fn open(&self, want: usize) -> Result<Box<dyn StateStore>, StateError> {
        let (counts, changed) = &*self.0;
        let mut c = counts.lock().unwrap();
        c.in_flight += 1;
        c.peak = c.peak.max(c.in_flight);
        changed.notify_all();
        let (mut c, waited) = changed
            .wait_timeout_while(c, GATE_WAIT, |c| c.peak < want && !c.gave_up)
            .unwrap();
        if waited.timed_out() {
            c.gave_up = true;
            changed.notify_all();
        }
        c.in_flight -= 1;
        c.done += 1;
        Ok(Box::new(MemoryStore::default()))
    }

    /// The most opens seen in flight at once, and how many finished.
    fn counts(&self) -> (usize, usize) {
        let c = self.0.0.lock().unwrap();
        (c.peak, c.done)
    }
}

/// A node given every partition in one assignment opens them all at once,
/// so a takeover does not take the sum of the partitions' open times.
#[tokio::test]
async fn assigned_partitions_open_concurrently() {
    let (_storage, name, _client) = setup("cluster-open").await;
    let gate = OpenGate::default();
    let factory_gate = gate.clone();
    let node = Node::builder()
        .storage(node_storage())
        .node_id("node-1")
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(&name))
        .store_factory(move |_, _| factory_gate.open(PARTITIONS as usize))
        .build()
        .unwrap();
    let (stop, stopped_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped_rx.await;
    }));
    wait_until("every partition's store is opened", || {
        gate.counts().1 == PARTITIONS as usize
    })
    .await;
    let (peak, _) = gate.counts();
    assert_eq!(
        peak, PARTITIONS as usize,
        "store opens in flight at once: {peak} of {PARTITIONS}"
    );
    stopped(Running { stop, handle }.request_stop()).await;
}

/// Partition count of the encrypted type in the rebalance test.
const ENC_PARTITIONS: i32 = 4;
/// Counter agents in the rebalance test.
const ENC_AGENTS: usize = 40;
/// Commands sent in each phase of the rebalance test.
const ENC_PHASE: usize = 80;

/// Starts node `node_id` running the counter as encrypted agent type `name`
/// with [`ENC_PARTITIONS`] partitions.
fn start_encrypted(storage: Arc<dyn Storage>, name: &str, node_id: &str) -> Running {
    let node = Node::builder()
        .storage(storage)
        .node_id(node_id)
        .register::<Counter>(AgentOptions::new(ENC_PARTITIONS).name(name).encrypted(true))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

/// Sends commands `from..from + ENC_PHASE`: command `n` adds `n % 7 + 1` to
/// agent `n % ENC_AGENTS`, and is applied to that agent's reference harness too.
async fn send_encrypted_phase(
    client: &CommandClient,
    reference: &mut BTreeMap<String, AgentHarness<Counter>>,
    from: usize,
) {
    for n in from..from + ENC_PHASE {
        let agent = format!("acct-{}", n % ENC_AGENTS);
        let cmd = Cmd::Add {
            amount: (n % 7) as i64 + 1,
        };
        client.send_json(&agent, &cmd).await;
        reference
            .entry(agent.clone())
            .or_insert_with(|| AgentHarness::new(&agent))
            .send(cmd);
    }
}

/// Partitions of an encrypted type move when a node stops mid-traffic: the
/// node taking a partition over loads its keys and creates none for an
/// agent that has one, so every agent keeps exactly one key and every
/// record of it decrypts with that key.
#[tokio::test]
async fn encrypted_type_survives_a_rebalance() {
    let recoveries = Recoveries::global();
    let f = fixture().await;
    let storage = f.storage_with_liveness_timeout(LIVENESS_TIMEOUT);
    let name = f.unique_name("cluster-enc");
    storage.ensure(&name, ENC_PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    let mut reference = BTreeMap::new();

    let node1 = start_encrypted(node_storage(), &name, "node-1");
    let node2 = start_encrypted(node_storage(), &name, "node-2");
    wait_until("both nodes own partitions", || {
        !recoveries.of(&name, "node-1").is_empty() && !recoveries.of(&name, "node-2").is_empty()
    })
    .await;
    send_encrypted_phase(&client, &mut reference, 0).await;
    assert_outputs(&client, ENC_PHASE).await;

    // Node 1 stops while commands arrive: node 2 takes its partitions over.
    let node1 = node1.request_stop();
    send_encrypted_phase(&client, &mut reference, ENC_PHASE).await;
    stopped(node1).await;
    assert_outputs(&client, 2 * ENC_PHASE).await;
    wait_until("node 2 has taken over every partition", || {
        recoveries.of(&name, "node-2").len() == ENC_PARTITIONS as usize
    })
    .await;
    stopped(node2.request_stop()).await;

    JournalChecker::check(storage.as_ref(), &name, ENC_PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
    // Every command was processed once, and every counter ends where a
    // single node would have left it.
    let mut last: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    let mut count = 0;
    let mut records = Vec::new();
    let mut keys = BTreeMap::new();
    for p in 0..ENC_PARTITIONS {
        for o in storage.reader().read_outputs(&name, p).await.unwrap() {
            let out: Output = serde_json::from_slice(&o.payload).unwrap();
            count += 1;
            let entry = last.entry(o.agent_id).or_insert((0, 0));
            if o.seq > entry.0 {
                *entry = (o.seq, out.value);
            }
        }
        records.extend(storage.reader().read_partition(&name, p, 0).await.unwrap());
        for (agent, key) in storage.keys().load(&name, p).await.unwrap() {
            assert_eq!(partition_for(&agent, ENC_PARTITIONS), p, "{agent}");
            assert!(keys.insert(agent, key).is_none(), "a key in two partitions");
        }
    }
    assert_eq!(count, 2 * ENC_PHASE);
    let finals: BTreeMap<String, i64> = last.into_iter().map(|(a, (_, v))| (a, v)).collect();
    let expected: BTreeMap<String, i64> = reference
        .iter()
        .map(|(a, h)| (a.clone(), h.state().value))
        .collect();
    assert_eq!(finals.len(), ENC_AGENTS);
    assert_eq!(finals, expected);

    // One key per agent, and every record of the agent is sealed with it.
    assert_eq!(
        keys.keys().collect::<BTreeSet<_>>(),
        reference.keys().collect::<BTreeSet<_>>()
    );
    for (_, env) in &records {
        let key = &keys[&env.agent_id];
        if !env.payload.is_empty() {
            let enc = env.encryption.as_ref().expect("an unencrypted record");
            assert_eq!(enc.key_id, key.id(), "{env:?}");
        }
    }
}
