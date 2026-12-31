//! Integration tests for the node's processing loop, on the storage of `TRUSO_TEST_STORAGE`.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use counter::{Cmd, Counter, Output};
use echo_llm::EchoLlm;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, OnceCell, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_core::{
    Agent, AgentCell, Codec, Ctx, Decision, Envelope, Input, JsonCodec, Kind, LlmOutput,
    LlmRequest, Role, StopReason, TEXT_CODEC, Usage, apply_journal,
};
use truso_effects::{
    FakeLlm, LlmError, LlmProvider, McpOptions, McpServer, Semantics, Tool, ToolCall, ToolError,
};
use truso_kafka::TopicSet;
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_storage::{
    CommandSink, DeadReason, DeadRecord, Storage, StorageError, commands_store, headers,
    partition_for,
};
use truso_testkit::{
    Backend, CommandClient, JournalChecker, McpTestServer, StorageFixture, skip_unless,
};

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

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// Sets up the agent type's storage, so commands sent before the node starts
/// do not set it up with a default layout.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

fn start(storage: Arc<dyn Storage>, name: &str) -> Running {
    start_agent::<Counter>(storage, name)
}

/// Starts a node running agent `A` as agent type `name`.
fn start_agent<A: Agent>(storage: Arc<dyn Storage>, name: &str) -> Running {
    let node = Node::builder()
        .storage(storage)
        .register::<A>(AgentOptions::new(PARTITIONS).name(name))
        .build()
        .unwrap();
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

fn add(amount: i64) -> Cmd {
    Cmd::Add { amount }
}

/// Value of the agent's output with the highest seq.
fn last_value(outs: &[(String, u64, Output)], agent: &str) -> i64 {
    outs.iter()
        .filter(|(a, _, _)| a == agent)
        .max_by_key(|(_, seq, _)| *seq)
        .map(|(_, _, o)| o.value)
        .unwrap_or_else(|| panic!("no output for {agent}"))
}

/// Every committed journal record of the agent type, partition by partition, in offset order.
async fn read_all_journal(
    storage: &Arc<dyn Storage>,
    name: &str,
    partitions: i32,
) -> Vec<Envelope> {
    let mut all = Vec::new();
    for p in 0..partitions {
        let records = timeout(T, storage.reader().read_partition(name, p, 0))
            .await
            .expect("journal read did not reach the end")
            .unwrap();
        all.extend(records.into_iter().map(|(_, env)| env));
    }
    all
}

/// Every committed output of the agent type, decoded, read to the end of each partition.
async fn read_all_outputs(
    storage: &Arc<dyn Storage>,
    name: &str,
    partitions: i32,
) -> Vec<(String, u64, Output)> {
    let mut all = Vec::new();
    for p in 0..partitions {
        let outs = timeout(T, storage.reader().read_outputs(name, p))
            .await
            .expect("outputs read did not reach the end")
            .unwrap();
        all.extend(outs.into_iter().map(|o| {
            let value = serde_json::from_slice(&o.payload).expect("decode output");
            (o.agent_id, o.seq, value)
        }));
    }
    all
}

fn count_kind(journal: &[Envelope], kind: Kind) -> usize {
    journal.iter().filter(|e| e.kind() == kind).count()
}

#[tokio::test]
async fn processes_commands_and_emits_outputs() {
    let (_storage, name, client) = setup("process").await;
    let node = start(node_storage(), &name);
    for a in ["a1", "a2", "a3"] {
        for _ in 0..5 {
            client.send_json(a, &add(1)).await;
        }
    }
    let outs = client.outputs::<Output>(15, T).await;
    assert_eq!(outs.len(), 15);
    for a in ["a1", "a2", "a3"] {
        assert_eq!(last_value(&outs, a), 5);
    }
    stop(node).await;
}

#[tokio::test]
async fn restart_recovers_state_from_journal() {
    let (_storage, name, client) = setup("recover").await;
    let node = start(node_storage(), &name);
    for _ in 0..5 {
        client.send_json("a1", &add(1)).await;
    }
    assert_eq!(client.outputs::<Output>(5, T).await.len(), 5);
    stop(node).await;

    let node = start(node_storage(), &name);
    client.send_json("a1", &add(1)).await;
    let outs = client.outputs::<Output>(6, T).await;
    assert_eq!(outs.len(), 6);
    assert_eq!(last_value(&outs, "a1"), 6);
    stop(node).await;
}

#[tokio::test]
async fn restart_does_not_reprocess_committed_commands() {
    let (storage, name, client) = setup("no-reprocess").await;
    let node = start(node_storage(), &name);
    for _ in 0..5 {
        client.send_json("a1", &add(1)).await;
    }
    assert_eq!(client.outputs::<Output>(5, T).await.len(), 5);
    stop(node).await;

    // One more command after the restart: its output proves the node is live
    // and has processed everything it is going to before it stops.
    let node = start(node_storage(), &name);
    client.send_json("a1", &add(1)).await;
    let outs = client.outputs::<Output>(6, T).await;
    assert_eq!(outs.len(), 6);
    stop(node).await;

    // Read to the end: a reprocessed command would add an output and an input
    // record, and would push the last value past 6.
    let outs = read_all_outputs(&storage, &name, PARTITIONS).await;
    assert_eq!(outs.len(), 6, "committed commands were processed again");
    assert_eq!(last_value(&outs, "a1"), 6);
    let journal = read_all_journal(&storage, &name, PARTITIONS).await;
    assert_eq!(count_kind(&journal, Kind::InputReceived), 6);
}

#[tokio::test]
async fn poison_command_is_rejected_and_loop_continues() {
    let (storage, name, client) = setup("poison").await;
    let node = start(node_storage(), &name);
    client.send_json("a1", &add(1)).await;
    client.send_raw("a1", b"not json").await;
    client.send_json("a1", &add(1)).await;
    let outs = client.outputs::<Output>(2, T).await;
    assert_eq!(outs.len(), 2);
    assert_eq!(last_value(&outs, "a1"), 2);
    stop(node).await;
    let journal = read_all_journal(&storage, &name, PARTITIONS).await;
    assert_eq!(count_kind(&journal, Kind::InputRejected), 1);
}

#[tokio::test]
async fn journal_seq_is_contiguous_per_agent() {
    let (storage, name, client) = setup("contiguous").await;
    let node = start(node_storage(), &name);
    let agents = ["c1", "c2", "c3", "c4", "c5"];
    for i in 0..6 {
        // The undecodable command goes first: an output of the same agent
        // follows it in the partition, so once all 30 outputs are read every
        // rejection is journaled too.
        client
            .send_raw(agents[i as usize % agents.len()], b"{")
            .await;
        for a in agents {
            client.send_json(a, &add(i)).await;
        }
    }
    assert_eq!(client.outputs::<Output>(30, T).await.len(), 30);
    stop(node).await;

    let journal = read_all_journal(&storage, &name, PARTITIONS).await;
    let mut seqs: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for env in &journal {
        seqs.entry(env.agent_id.clone()).or_default().push(env.seq);
    }
    assert_eq!(seqs.len(), agents.len());
    for (agent, s) in seqs {
        let expected: Vec<u64> = (1..=s.len() as u64).collect();
        assert_eq!(s, expected, "seqs of {agent}");
    }
    assert_eq!(count_kind(&journal, Kind::InputRejected), 6);
}

#[tokio::test]
async fn startup_fails_on_partition_mismatch() {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name("mismatch"));
    storage.ensure(&name, 4).await.unwrap();
    let node = Node::builder()
        .storage(node_storage())
        .register::<Counter>(AgentOptions::new(8).name(name.as_str()))
        .build()
        .unwrap();
    let res = timeout(T, node.run(std::future::pending()))
        .await
        .expect("run did not fail");
    assert!(
        matches!(
            &res,
            Err(RuntimeError::Storage(StorageError::LayoutMismatch { setting, .. }))
                if setting == "partitions"
        ),
        "{res:?}"
    );
}

/// Holds every `handle` of [`Gated`] until it is opened. Only
/// `graceful_shutdown_leaves_no_open_transaction` runs `Gated`.
struct Gate {
    open: Mutex<bool>,
    opened: Condvar,
    /// Notified at each `handle` that reaches the gate.
    entered: Notify,
    /// Set by a `handle` that stopped waiting because [`GATE_WAIT`] passed with the
    /// gate still closed; later calls then do not wait, so the node can
    /// stop and the test fail on the flag. A panic in `handle` would not
    /// fail the test: the runner catches it and dead-letters the command.
    timed_out: AtomicBool,
}

/// Longest wait of a `handle` at [`GATE`]: well within the test's wait of
/// [`T`] for the node to stop, so a gate that never opens fails the test on
/// [`Gate::timed_out`] rather than on that wait.
const GATE_WAIT: Duration = Duration::from_secs(30);

static GATE: Gate = Gate {
    open: Mutex::new(false),
    opened: Condvar::new(),
    entered: Notify::const_new(),
    timed_out: AtomicBool::new(false),
};

impl Gate {
    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.opened.notify_all();
    }
}

/// [`Counter`] whose `handle` blocks its thread at [`GATE`] until the gate
/// is opened, or until [`GATE_WAIT`] has passed, which it records in
/// [`Gate::timed_out`] for the test to fail on.
struct Gated;

impl Agent for Gated {
    const TYPE: &'static str = "gated";
    type State = <Counter as Agent>::State;
    type Command = Cmd;
    type Event = <Counter as Agent>::Event;

    fn handle(state: &Self::State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Self::Event> {
        GATE.entered.notify_one();
        let open = GATE.open.lock().unwrap();
        let (_open, waited) = GATE
            .opened
            .wait_timeout_while(open, GATE_WAIT, |open| {
                !*open && !GATE.timed_out.load(Ordering::SeqCst)
            })
            .unwrap();
        if waited.timed_out() {
            GATE.timed_out.store(true, Ordering::SeqCst);
        }
        Counter::handle(state, input, ctx)
    }

    fn apply(state: &mut Self::State, event: &Self::Event) {
        Counter::apply(state, event);
    }
}

/// A stop requested while `handle` runs takes effect after the batch in
/// hand: that batch is committed whole, the commands not yet handed out are
/// left uncommitted, and no transaction is left open. The runner checks the
/// stop only between batches, and a batch begins and commits its transaction
/// within one `commit` call, so the stop cannot land inside a transaction.
///
/// Multi-threaded: `Gated::handle` blocks its worker thread, and the node's
/// own task must run meanwhile to pass the stop on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_leaves_no_open_transaction() {
    const PER_AGENT: i64 = 40;
    let agents = ["g1", "g2", "g3"];
    let total = agents.len() * PER_AGENT as usize;
    let (storage, name, client) = setup("shutdown").await;
    for _ in 0..PER_AGENT {
        for a in agents {
            client.send_json(a, &add(1)).await;
        }
    }
    let node = Node::builder()
        .storage(node_storage())
        .register::<Gated>(AgentOptions::new(PARTITIONS).name(name.as_str()))
        .build()
        .unwrap();
    let (stop_tx, stopped) = oneshot::channel::<()>();
    let (asked_tx, asked) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
        let _ = asked_tx.send(());
    }));

    // The first batch is in `handle`: ask for the stop, then let it go on.
    timeout(T, GATE.entered.notified())
        .await
        .expect("handle was never called");
    stop_tx.send(()).unwrap();
    // `Node::run` passes the stop to its runners right after the shutdown
    // future returns, in the same poll; the runner sees it once it has
    // committed the batch in hand, which takes storage round trips.
    asked.await.unwrap();
    GATE.open();
    timeout(T, handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
    assert!(
        !GATE.timed_out.load(Ordering::SeqCst),
        "handle went on without the gate"
    );

    // read_committed reads stop at the first open transaction; reaching the end proves there is none.
    let journal = read_all_journal(&storage, &name, PARTITIONS).await;
    let committed = count_kind(&journal, Kind::InputReceived);
    // The batch in hand (at most 64 commands, the default batch size) and nothing after it.
    assert!(
        (1..total).contains(&committed),
        "{committed} of {total} commands committed"
    );
    let outs = read_all_outputs(&storage, &name, PARTITIONS).await;
    assert_eq!(outs.len(), committed);

    let node = start_agent::<Gated>(node_storage(), &name);
    let outs = client.outputs::<Output>(total, T).await;
    assert_eq!(outs.len(), total);
    stop(node).await;
    // Read to the end: a command processed twice would add an input record
    // and an output, and push its agent's value past PER_AGENT.
    let outs = read_all_outputs(&storage, &name, PARTITIONS).await;
    assert_eq!(outs.len(), total);
    for a in agents {
        assert_eq!(last_value(&outs, a), PER_AGENT);
    }
    let journal = read_all_journal(&storage, &name, PARTITIONS).await;
    assert_eq!(count_kind(&journal, Kind::InputReceived), total);
    assert_history_clean(&storage, &name).await;
}

// ---- LLM effects -----------------------------------------------------------

/// Starts a node running `EchoLlm` as agent type `name` with `llm` as its provider.
fn start_llm(storage: Arc<dyn Storage>, name: &str, llm: Arc<dyn LlmProvider>) -> Running {
    let node = Node::builder()
        .storage(storage)
        .llm(llm)
        .register::<EchoLlm>(AgentOptions::new(PARTITIONS).name(name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

fn ask(text: &str) -> echo_llm::Cmd {
    echo_llm::Cmd::Ask { text: text.into() }
}

/// Every committed journal record of `agent`, in seq order.
async fn journal_for(storage: &Arc<dyn Storage>, name: &str, agent: &str) -> Vec<Envelope> {
    let p = partition_for(agent, PARTITIONS);
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == agent)
        .collect()
}

fn kinds(journal: &[Envelope]) -> Vec<Kind> {
    journal.iter().map(Envelope::kind).collect()
}

/// Waits until `agent`'s journal holds `n` records of `kind`, and returns it.
async fn await_journal_kind(
    storage: &Arc<dyn Storage>,
    name: &str,
    agent: &str,
    kind: Kind,
    n: usize,
) -> Vec<Envelope> {
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let j = journal_for(storage, name, agent).await;
        if count_kind(&j, kind) >= n {
            return j;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "journal of {agent} never held {n} {kind:?}: {:?}",
            kinds(&j)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Folds `agent`'s committed journal into its state.
async fn echo_state(storage: &Arc<dyn Storage>, name: &str, agent: &str) -> AgentCell<EchoLlm> {
    let mut cell = AgentCell::default();
    for env in journal_for(storage, name, agent).await {
        apply_journal(&mut cell, &env).unwrap();
    }
    cell
}

/// A provider whose calls never complete; signals each call it starts.
struct Stalled {
    started: Notify,
}

impl LlmProvider for Stalled {
    fn complete<'a>(
        &'a self,
        _req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        self.started.notify_one();
        Box::pin(std::future::pending())
    }
}

/// A provider whose calls fail with a permanent error.
struct Broken;

impl LlmProvider for Broken {
    fn complete<'a>(
        &'a self,
        _req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(async { Err(LlmError::Permanent("bad request".into())) })
    }
}

/// A provider that counts the calls running, and holds each until the gate
/// is opened, then answers it.
struct HeldLlm {
    gate: Semaphore,
    running: AtomicU32,
    most_running: AtomicU32,
}

impl LlmProvider for HeldLlm {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(async move {
            let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_running.fetch_max(now, Ordering::SeqCst);
            // Never closed.
            let _open = self.gate.acquire().await;
            let answered = FakeLlm::new().complete(req).await;
            self.running.fetch_sub(1, Ordering::SeqCst);
            answered
        })
    }
}

#[tokio::test]
async fn two_agent_types_share_one_limit() {
    const CALLS: usize = 4;
    let (storage, first, first_client) = setup("limit-first").await;
    let (_storage, second, second_client) = setup("limit-second").await;
    let llm = Arc::new(HeldLlm {
        gate: Semaphore::new(0),
        running: AtomicU32::new(0),
        most_running: AtomicU32::new(0),
    });
    let node = Node::builder()
        .storage(node_storage())
        .llm(llm.clone())
        .max_concurrent_effects(NonZeroUsize::new(2))
        .register::<EchoLlm>(AgentOptions::new(PARTITIONS).name(&first))
        .register::<EchoLlm>(AgentOptions::new(PARTITIONS).name(&second))
        .build()
        .unwrap();
    let (stop_node, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    let node = Running {
        stop: stop_node,
        handle,
    };
    for i in 0..CALLS {
        first_client
            .send_json(&format!("chat-{i}"), &ask("hi"))
            .await;
        second_client
            .send_json(&format!("chat-{i}"), &ask("hi"))
            .await;
    }
    // Both types have ordered all their calls, so all are dispatched or about
    // to be; with a limit per type, two of each would now run.
    for name in [&first, &second] {
        timeout(T, async {
            loop {
                let journal = read_all_journal(&storage, name, PARTITIONS).await;
                if count_kind(&journal, Kind::LlmIntent) == CALLS {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the calls were not all ordered");
    }
    timeout(T, async {
        while llm.running.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("two calls never ran at once");
    // Time for a third call to start, if the limit let it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(llm.running.load(Ordering::SeqCst), 2);
    llm.gate.add_permits(2 * CALLS);
    for client in [&first_client, &second_client] {
        let outs = client.outputs::<echo_llm::Output>(CALLS, T).await;
        assert_eq!(outs.len(), CALLS);
    }
    assert_eq!(llm.most_running.load(Ordering::SeqCst), 2);
    stop(node).await;
}

#[tokio::test]
async fn failed_llm_call_is_journaled_and_delivered() {
    let (storage, name, client) = setup("llm-failed").await;
    let node = start_llm(node_storage(), &name, Arc::new(Broken));
    client.send_json("chat-1", &ask("hi")).await;
    let outs = client.outputs::<echo_llm::FailedOutput>(1, T).await;
    assert_eq!(outs.len(), 1, "the failure never reached the agent");
    stop(node).await;

    let j = journal_for(&storage, &name, "chat-1").await;
    let call_id = j[1].call_id.clone().unwrap();
    assert_eq!(outs[0].2.failed, call_id);
    assert_eq!(
        kinds(&j),
        [
            Kind::InputReceived,
            Kind::LlmIntent,
            Kind::InputReceived,
            Kind::LlmFailed,
            Kind::OutputEmitted
        ]
    );
    assert!(j[2].payload.is_empty());
    assert_eq!(j[3].call_id.as_deref(), Some(call_id.as_str()));
    assert_eq!(
        j[3].reason.as_deref(),
        Some("permanent LLM error: bad request")
    );
    let cell = echo_state(&storage, &name, "chat-1").await;
    assert!(
        cell.pending_calls.is_empty(),
        "the failed call is still pending"
    );
}

#[tokio::test]
async fn llm_intent_and_result_are_journaled() {
    let (storage, name, client) = setup("llm-journal").await;
    let node = start_llm(node_storage(), &name, Arc::new(FakeLlm::new()));
    client.send_json("chat-1", &ask("hi")).await;
    let outs = client.outputs::<echo_llm::Output>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.answer, "echo: hi");
    stop(node).await;
    let j = journal_for(&storage, &name, "chat-1").await;
    assert_eq!(
        kinds(&j),
        [
            Kind::InputReceived,
            Kind::LlmIntent,
            Kind::InputReceived,
            Kind::LlmResult,
            Kind::Event,
            Kind::OutputEmitted
        ]
    );
    assert!(j[2].payload.is_empty(), "the result is journaled twice");
    assert_eq!(j[3].payload_codec, JsonCodec::NAME);
    let output: LlmOutput = JsonCodec::decode(&j[3].payload).unwrap();
    assert_eq!(output.message.role, Role::Assistant);
    assert_eq!(output.message.text(), "echo: hi");
    assert_eq!(output.stop, StopReason::EndTurn);
    assert_eq!(output.usage, Usage::default());
    assert_eq!(output.model, "fake");
}

#[tokio::test]
async fn replay_does_not_call_the_llm_again() {
    let (_storage, name, client) = setup("llm-replay").await;
    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(node_storage(), &name, llm.clone());
    client.send_json("chat-1", &ask("hi")).await;
    assert_eq!(client.outputs::<echo_llm::Output>(1, T).await.len(), 1);
    assert_eq!(llm.calls(), 1);
    stop(node).await;

    // A fresh provider for the restarted node: a second Ask, answered, proves
    // the node is live and past recovery; only that one call may reach it.
    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(node_storage(), &name, llm.clone());
    client.send_json("chat-1", &ask("again")).await;
    let outs = client.outputs::<echo_llm::Output>(2, T).await;
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[1].2.answer, "echo: again");
    stop(node).await;
    assert_eq!(llm.calls(), 1, "a call with a journaled result ran again");
}

#[tokio::test]
async fn pending_call_is_redispatched_after_restart_and_handled_once() {
    let (storage, name, client) = setup("llm-pending").await;
    let stalled = Arc::new(Stalled {
        started: Notify::new(),
    });
    let node = start_llm(node_storage(), &name, stalled.clone());
    client.send_json("chat-1", &ask("hi")).await;
    timeout(T, stalled.started.notified())
        .await
        .expect("the LLM call was never started");
    stop(node).await;
    let pending = echo_state(&storage, &name, "chat-1").await;
    assert_eq!(pending.pending_calls.len(), 1);

    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(node_storage(), &name, llm.clone());
    let outs = client.outputs::<echo_llm::Output>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.answer, "echo: hi");
    stop(node).await;

    assert_eq!(llm.calls(), 1);
    let cell = echo_state(&storage, &name, "chat-1").await;
    assert_eq!(cell.state.answers.len(), 1);
    assert!(cell.pending_calls.is_empty());
    let j = journal_for(&storage, &name, "chat-1").await;
    assert_eq!(count_kind(&j, Kind::LlmResult), 1);
}

#[tokio::test]
async fn duplicate_result_is_journaled_as_ignored() {
    let (storage, name, client) = setup("llm-duplicate").await;
    let node = start_llm(node_storage(), &name, Arc::new(FakeLlm::new()));
    client.send_json("chat-1", &ask("hi")).await;
    assert_eq!(client.outputs::<echo_llm::Output>(1, T).await.len(), 1);

    let j = journal_for(&storage, &name, "chat-1").await;
    let intent = j.iter().find(|e| e.kind() == Kind::LlmIntent).unwrap();
    let call_id = intent.call_id.clone().unwrap();
    let answer = j.iter().find(|e| e.kind() == Kind::LlmResult).unwrap();
    let producer = storage.command_sink(&name).unwrap();
    producer
        .send(
            "chat-1",
            &answer.payload,
            &[
                (headers::KIND, headers::KIND_LLM_RESULT),
                (headers::CALL_ID, &call_id),
                (headers::CODEC, JsonCodec::NAME),
            ],
        )
        .await
        .unwrap();

    let j = await_journal_kind(&storage, &name, "chat-1", Kind::DuplicateResultIgnored, 1).await;
    assert_eq!(count_kind(&j, Kind::DuplicateResultIgnored), 1);
    assert_eq!(count_kind(&j, Kind::LlmResult), 1);
    let outs = client
        .outputs::<echo_llm::Output>(2, Duration::from_secs(5))
        .await;
    assert_eq!(outs.len(), 1, "the duplicate result emitted an output");
    stop(node).await;
}

/// A command produced with another partitioner (not where murmur2 puts its
/// key) is dead-lettered (decision 023): it is not journaled and its LLM call
/// is never made. Before 023 it was processed where it landed, and the result
/// had to follow it there.
#[tokio::test]
async fn misplaced_ask_is_dead_lettered_without_calling_the_llm() {
    let (storage, name, client) = setup("llm-placement").await;
    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(node_storage(), &name, llm.clone());
    let agent = "chat-1";
    let placed = (partition_for(agent, PARTITIONS) + 1) % PARTITIONS;
    let producer = storage.command_sink(&name).unwrap();
    let payload = serde_json::to_vec(&ask("hi")).unwrap();
    producer
        .send_to_partition(placed, agent, &payload, &[])
        .await
        .unwrap();
    let dead = await_dead(&storage, &name, 1).await;
    assert_eq!(dead[0].reason, DeadReason::Misplaced);

    // A well-placed Ask is answered: the node is live, and its one call is the only one.
    client.send_json(agent, &ask("again")).await;
    let outs = client.outputs::<echo_llm::Output>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.answer, "echo: again");
    stop(node).await;

    assert_eq!(llm.calls(), 1, "the misplaced Ask called the LLM");
    let all = read_all_journal(&storage, &name, PARTITIONS).await;
    assert_eq!(count_kind(&all, Kind::LlmIntent), 1);
    assert_eq!(count_kind(&all, Kind::DuplicateResultIgnored), 0);
    assert_history_clean(&storage, &name).await;
}

// ---- Dead letters ------------------------------------------------------------

/// A counter whose `apply` panics on `Boomed`, and whose `Grow` records an
/// event of about `bytes` bytes.
struct Bomb;

#[derive(Serialize, Deserialize, Default, Clone)]
struct BombState {
    value: i64,
}

#[derive(Serialize, Deserialize)]
enum BombCmd {
    Add { amount: i64 },
    Boom,
    Grow { bytes: usize },
}

#[derive(Serialize, Deserialize)]
enum BombEvent {
    Added { amount: i64 },
    Boomed,
    Grown { filler: String },
}

impl Agent for Bomb {
    const TYPE: &'static str = "bomb";
    type State = BombState;
    type Command = BombCmd;
    type Event = BombEvent;

    fn handle(state: &BombState, input: Input<BombCmd>, ctx: &mut Ctx) -> Decision<BombEvent> {
        match input {
            Input::Command(BombCmd::Add { amount }) => {
                ctx.emit(&Output {
                    value: state.value + amount,
                });
                Decision::Accept(vec![BombEvent::Added { amount }])
            }
            Input::Command(BombCmd::Boom) => Decision::Accept(vec![BombEvent::Boomed]),
            Input::Command(BombCmd::Grow { bytes }) => Decision::Accept(vec![BombEvent::Grown {
                filler: "x".repeat(bytes),
            }]),
            _ => Decision::Reject("bomb accepts only commands".to_owned()),
        }
    }

    fn apply(state: &mut BombState, event: &BombEvent) {
        match event {
            BombEvent::Added { amount } => state.value += amount,
            BombEvent::Boomed => panic!("bomb went off"),
            BombEvent::Grown { .. } => {}
        }
    }
}

/// Waits until the dead-letter topic holds `n` records, and returns them.
async fn await_dead(storage: &Arc<dyn Storage>, name: &str, n: usize) -> Vec<DeadRecord> {
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let dead = timeout(T, storage.reader().read_dead(name))
            .await
            .expect("dead-letter read did not reach the end")
            .unwrap();
        if dead.len() >= n {
            return dead;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "dead-letter topic never held {n} records: {dead:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The last value of header `name` of `rec`, as UTF-8.
fn header<'a>(rec: &'a DeadRecord, name: &str) -> Option<&'a str> {
    rec.headers
        .iter()
        .rev()
        .find(|(k, _)| k == name)
        .map(|(_, v)| std::str::from_utf8(v).unwrap())
}

/// Sends `cmd` to `agent` and returns its commands partition and offset.
async fn send_cmd(
    producer: &Arc<dyn CommandSink>,
    agent: &str,
    cmd: &impl Serialize,
) -> (i32, i64) {
    let payload = serde_json::to_vec(cmd).unwrap();
    producer.send(agent, &payload, &[]).await.unwrap()
}

async fn assert_history_clean(storage: &Arc<dyn Storage>, name: &str) {
    timeout(T, JournalChecker::check(storage.as_ref(), name, PARTITIONS))
        .await
        .expect("check did not finish")
        .unwrap()
        .assert_clean();
}

#[tokio::test]
async fn keyless_record_is_dead_lettered_and_node_continues() {
    let (storage, name, client) = setup("dead-keyless").await;
    let node = start(node_storage(), &name);
    let producer = storage.command_sink(&name).unwrap();
    let p = partition_for("a", PARTITIONS);
    let (_, keyless) = producer
        .send_raw(p, None, b"{\"Add\":{\"amount\":5}}", &[])
        .await
        .unwrap();
    let (_, good) = send_cmd(&producer, "a", &add(1)).await;
    assert!(good > keyless);

    let outs = client.outputs::<Output>(1, T).await;
    assert_eq!(outs.len(), 1, "the node did not continue");
    assert_eq!(last_value(&outs, "a"), 1);
    let dead = await_dead(&storage, &name, 1).await;
    stop(node).await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::NoKey);
    assert_eq!((dead[0].partition, dead[0].offset), (p, keyless));
    assert_eq!(dead[0].key, None);
    // `<commands store>:<partition>:<offset>`, the store named
    // `truso.<name>.commands` on every backend.
    let source = format!("{}:{p}:{keyless}", commands_store(&name));
    assert_eq!(
        header(&dead[0], headers::DEAD_SOURCE),
        Some(source.as_str())
    );
    assert_eq!(header(&dead[0], headers::DEAD_REASON), Some("no_key"));
    let committed = storage
        .reader()
        .committed_offsets(&name, PARTITIONS)
        .await
        .unwrap();
    assert_eq!(committed[p as usize], Some(good + 1));
    assert_history_clean(&storage, &name).await;
}

/// A command keyed by an id holding U+0000 does not stop the node. A send
/// refuses such an agent id on every backend, so the record is stored with
/// `send_raw` (as one stored before the refusal, or by a tool, would be):
/// it is processed (Kafka) or dead-lettered as `bad_key` (PostgreSQL, whose
/// `text` columns cannot hold the id), and the next command of its
/// partition is processed after it.
#[tokio::test]
async fn agent_id_with_nul_does_not_stop_the_node() {
    const NUL_ID: &str = "nul\0id";
    let (storage, name, client) = setup("dead-nul").await;
    let node = start(node_storage(), &name);
    let producer = storage.command_sink(&name).unwrap();
    let p = partition_for(NUL_ID, PARTITIONS);
    let good_id = (0..)
        .map(|i| format!("a{i}"))
        .find(|id| partition_for(id, PARTITIONS) == p)
        .unwrap();
    assert!(matches!(
        producer.send(NUL_ID, b"{}", &[]).await,
        Err(StorageError::Config(_))
    ));
    let payload = serde_json::to_vec(&add(5)).unwrap();
    let (_, nul_at) = producer
        .send_raw(p, Some(NUL_ID.as_bytes()), &payload, &[])
        .await
        .unwrap();
    let (_, good) = send_cmd(&producer, &good_id, &add(1)).await;
    assert!(good > nul_at);

    let dead_lettered = fixture().await.backend() == Backend::Postgres;
    let outs = client
        .outputs::<Output>(if dead_lettered { 1 } else { 2 }, T)
        .await;
    assert_eq!(last_value(&outs, &good_id), 1, "the node did not continue");
    if dead_lettered {
        let dead = await_dead(&storage, &name, 1).await;
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].reason, DeadReason::BadKey);
        assert_eq!((dead[0].partition, dead[0].offset), (p, nul_at));
        assert_eq!(dead[0].key.as_deref(), Some(NUL_ID.as_bytes()));
    } else {
        assert_eq!(last_value(&outs, NUL_ID), 5);
    }
    stop(node).await;
    let committed = storage
        .reader()
        .committed_offsets(&name, PARTITIONS)
        .await
        .unwrap();
    assert_eq!(committed[p as usize], Some(good + 1));
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn misplaced_command_is_dead_lettered() {
    let (storage, name, client) = setup("dead-misplaced").await;
    let node = start(node_storage(), &name);
    let producer = storage.command_sink(&name).unwrap();
    let home = partition_for("a", PARTITIONS);
    let other = (home + 1) % PARTITIONS;
    let payload = serde_json::to_vec(&add(10)).unwrap();
    let (_, misplaced) = producer
        .send_to_partition(other, "a", &payload, &[])
        .await
        .unwrap();
    send_cmd(&producer, "a", &add(1)).await;

    let outs = client.outputs::<Output>(1, T).await;
    assert_eq!(
        last_value(&outs, "a"),
        1,
        "the misplaced command was processed"
    );
    let dead = await_dead(&storage, &name, 1).await;
    stop(node).await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::Misplaced);
    assert_eq!((dead[0].partition, dead[0].offset), (other, misplaced));
    assert_eq!(dead[0].key.as_deref(), Some(&b"a"[..]));
    assert_eq!(dead[0].payload, payload);
    let records = timeout(T, storage.reader().read_partition(&name, other, 0))
        .await
        .unwrap()
        .unwrap();
    assert!(
        records.iter().all(|(_, e)| e.agent_id != "a"),
        "the misplaced command was journaled"
    );
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn panicking_agent_is_dead_lettered() {
    let (storage, name, client) = setup("dead-panic").await;
    let node = start_agent::<Bomb>(node_storage(), &name);
    let producer = storage.command_sink(&name).unwrap();
    send_cmd(&producer, "a", &BombCmd::Add { amount: 1 }).await;
    let (_, boom) = send_cmd(&producer, "a", &BombCmd::Boom).await;
    send_cmd(&producer, "a", &BombCmd::Add { amount: 2 }).await;

    let outs = client.outputs::<Output>(2, T).await;
    assert_eq!(outs.len(), 2);
    assert_eq!(last_value(&outs, "a"), 3);
    let dead = await_dead(&storage, &name, 1).await;
    stop(node).await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::AgentPanic);
    assert_eq!(dead[0].offset, boom);
    let j = journal_for(&storage, &name, "a").await;
    let seqs: Vec<u64> = j.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=6).collect::<Vec<_>>());
    assert_eq!(
        kinds(&j),
        [
            Kind::InputReceived,
            Kind::Event,
            Kind::OutputEmitted,
            Kind::InputReceived,
            Kind::Event,
            Kind::OutputEmitted
        ]
    );
    assert!(j.iter().all(|e| e.cause.as_ref().unwrap().offset != boom));
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn oversized_journal_record_is_dead_lettered() {
    let (storage, name, client) = setup("dead-large").await;
    // The node's clients refuse records over 10 000 bytes.
    let small = fixture().await.storage_with_record_limit(10_000);
    let node = start_agent::<Bomb>(small, &name);
    let producer = storage.command_sink(&name).unwrap();
    let (_, grow) = send_cmd(&producer, "a", &BombCmd::Grow { bytes: 20_000 }).await;
    send_cmd(&producer, "a", &BombCmd::Add { amount: 1 }).await;

    let outs = client.outputs::<Output>(1, T).await;
    assert_eq!(last_value(&outs, "a"), 1);
    let dead = await_dead(&storage, &name, 1).await;
    stop(node).await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::TooLarge);
    assert_eq!(dead[0].offset, grow);
    let j = journal_for(&storage, &name, "a").await;
    assert_eq!(
        kinds(&j),
        [Kind::InputReceived, Kind::Event, Kind::OutputEmitted]
    );
    assert_eq!(j[0].seq, 1, "seqs of the aborted step were used");
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn restart_does_not_reprocess_dead_records() {
    let (storage, name, client) = setup("dead-restart").await;
    let node = start(node_storage(), &name);
    let producer = storage.command_sink(&name).unwrap();
    let home = partition_for("a", PARTITIONS);
    producer.send_raw(home, None, b"{}", &[]).await.unwrap();
    let payload = serde_json::to_vec(&add(10)).unwrap();
    producer
        .send_to_partition((home + 1) % PARTITIONS, "a", &payload, &[])
        .await
        .unwrap();
    assert_eq!(await_dead(&storage, &name, 2).await.len(), 2);
    stop(node).await;

    // A command after the restart: its output proves the node is live and
    // past recovery.
    let node = start(node_storage(), &name);
    send_cmd(&producer, "a", &add(1)).await;
    let outs = client.outputs::<Output>(1, T).await;
    assert_eq!(last_value(&outs, "a"), 1);
    stop(node).await;

    let dead = await_dead(&storage, &name, 2).await;
    assert_eq!(dead.len(), 2, "dead records were dead-lettered again");
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn dead_record_too_large_is_written_without_its_payload() {
    let (storage, name, client) = setup("dead-truncated").await;
    // The node's clients refuse records over 10 000 bytes; the topics accept
    // about 1 MB. The command fits the topic, but its InputReceived record
    // (which carries the payload) and its dead copy do not fit the node.
    let small = fixture().await.storage_with_record_limit(10_000);
    let node = start(small, &name);
    let padded = format!(r#"{{"Add":{{"amount":5}}{}}}"#, " ".repeat(20_000));
    let len = padded.len();
    client.send_raw("a", padded.as_bytes()).await;
    client.send_json("a", &add(1)).await;

    let outs = client.outputs::<Output>(1, T).await;
    assert_eq!(outs.len(), 1, "the node did not continue");
    assert_eq!(last_value(&outs, "a"), 1);
    let dead = await_dead(&storage, &name, 1).await;
    stop(node).await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::TooLarge);
    assert!(dead[0].payload.is_empty());
    assert_eq!(dead[0].truncated, Some(len));
    let len_text = len.to_string();
    assert_eq!(
        header(&dead[0], headers::DEAD_TRUNCATED),
        Some(len_text.as_str())
    );
    assert_eq!(dead[0].key.as_deref(), Some(&b"a"[..]));
    assert_eq!(header(&dead[0], headers::DEAD_REASON), Some("too_large"));
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn journal_record_refused_by_the_broker_is_dead_lettered() {
    let f = fixture().await;
    let why = "sets the journal topic's max.message.bytes with alter_topic_config";
    if skip_unless(f, Backend::Kafka, why) {
        return;
    }
    let k = f.kafka().expect("the Kafka fixture");
    let (storage, name, client) = setup("dead-broker-large").await;
    // The broker refuses journal records over 2 000 bytes; the node's client
    // allows 1 MB, so the refusal comes at commit.
    k.alter_topic_config(&TopicSet::new(&name).journal, "max.message.bytes", "2000");
    // A dynamic topic config reaches the broker shortly after the tool returns.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let node = start_agent::<Bomb>(node_storage(), &name);
    let producer = storage.command_sink(&name).unwrap();
    let (_, grow) = send_cmd(&producer, "a", &BombCmd::Grow { bytes: 5_000 }).await;
    send_cmd(&producer, "a", &BombCmd::Add { amount: 1 }).await;

    let outs = client.outputs::<Output>(1, T).await;
    assert_eq!(outs.len(), 1, "the node did not continue");
    assert_eq!(last_value(&outs, "a"), 1);
    let dead = await_dead(&storage, &name, 1).await;
    stop(node).await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::TooLarge);
    assert_eq!(dead[0].offset, grow);
    assert_eq!(dead[0].truncated, None);
    let j = journal_for(&storage, &name, "a").await;
    assert_eq!(
        kinds(&j),
        [Kind::InputReceived, Kind::Event, Kind::OutputEmitted]
    );
    assert_eq!(j[0].seq, 1, "seqs of the aborted step were used");
    assert_history_clean(&storage, &name).await;
}

// ---- Tool calls --------------------------------------------------------------

/// An agent that calls the tool its command names and emits each outcome.
struct Caller;

#[derive(Serialize, Deserialize, Default, Clone)]
struct CallerState {
    outcomes: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct CallTool {
    tool: String,
    args: serde_json::Value,
}

#[derive(Serialize, Deserialize)]
struct Answered {
    outcome: String,
}

/// What the agent emits for each outcome it is handed.
#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct CallerOutput {
    call: String,
    outcome: String,
}

impl Agent for Caller {
    const TYPE: &'static str = "caller";
    type State = CallerState;
    type Command = CallTool;
    type Event = Answered;

    fn handle(_state: &CallerState, input: Input<CallTool>, ctx: &mut Ctx) -> Decision<Answered> {
        match input {
            Input::Command(cmd) => {
                ctx.call_tool(&cmd.tool, &cmd.args);
                Decision::Accept(vec![])
            }
            Input::ToolResult(r) => {
                let outcome = format!("{:?}", r.outcome);
                ctx.emit(&CallerOutput {
                    call: r.call_id.to_string(),
                    outcome: outcome.clone(),
                });
                Decision::Accept(vec![Answered { outcome }])
            }
            Input::LateResult(r) => {
                let outcome = format!("late {:?}", r.outcome);
                ctx.emit(&CallerOutput {
                    call: r.call_id.to_string(),
                    outcome: outcome.clone(),
                });
                Decision::Accept(vec![Answered { outcome }])
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn apply(state: &mut CallerState, event: &Answered) {
        state.outcomes.push(event.outcome.clone());
    }
}

/// A tool that counts its calls and returns its arguments under `echo`.
struct Counted {
    name: &'static str,
    semantics: Semantics,
    calls: AtomicU32,
}

impl Counted {
    fn new(name: &'static str, semantics: Semantics) -> Arc<Self> {
        Arc::new(Counted {
            name,
            semantics,
            calls: AtomicU32::new(0),
        })
    }

    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Tool for Counted {
    fn name(&self) -> &str {
        self.name
    }

    fn semantics(&self) -> Semantics {
        self.semantics
    }

    fn schema(&self) -> serde_json::Value {
        serde_json::json!({"type": "object", "properties": {"n": {"type": "integer"}}})
    }

    fn call<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(serde_json::json!({ "echo": call.args })) })
    }
}

/// Starts a node running `Caller` as agent type `name`, with `tools`
/// registered and only `allowed` on its allow-list.
fn start_caller(
    storage: Arc<dyn Storage>,
    name: &str,
    tools: &[&Arc<Counted>],
    allowed: &[&str],
) -> Running {
    let tools = tools.iter().map(|t| Arc::clone(*t) as Arc<dyn Tool>);
    start_caller_with(storage, name, tools, allowed)
}

/// Starts a node running `Caller` as agent type `name`, with `tools`
/// registered and only `allowed` on its allow-list.
fn start_caller_with(
    storage: Arc<dyn Storage>,
    name: &str,
    tools: impl IntoIterator<Item = Arc<dyn Tool>>,
    allowed: &[&str],
) -> Running {
    let mut builder = Node::builder().storage(storage);
    for tool in tools {
        builder = builder.tool(tool);
    }
    let node = builder
        .register::<Caller>(
            AgentOptions::new(PARTITIONS)
                .name(name)
                .tools(allowed.iter().copied()),
        )
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

fn call_tool(tool: &str, args: serde_json::Value) -> CallTool {
    CallTool {
        tool: tool.to_owned(),
        args,
    }
}

/// Sends a `tool_result` command with `value` for call `call_id` of `agent`.
async fn send_tool_result(
    storage: &Arc<dyn Storage>,
    name: &str,
    agent: &str,
    call_id: &str,
    value: &serde_json::Value,
) {
    let producer = storage.command_sink(name).unwrap();
    producer
        .send(
            agent,
            &serde_json::to_vec(value).unwrap(),
            &[
                (headers::KIND, headers::KIND_TOOL_RESULT),
                (headers::CALL_ID, call_id),
                (headers::CODEC, "json"),
            ],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn tool_call_round_trip() {
    let (storage, name, client) = setup("tool-round-trip").await;
    let pay = Counted::new("pay", Semantics::AtMostOnce);
    let node = start_caller(node_storage(), &name, &[&pay], &["pay"]);
    client
        .send_json("a1", &call_tool("pay", serde_json::json!({"n": 7})))
        .await;
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1);
    stop(node).await;

    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(
        kinds(&j),
        [
            Kind::InputReceived,
            Kind::ToolIntent,
            Kind::InputReceived,
            Kind::ToolResult,
            Kind::Event,
            Kind::OutputEmitted
        ]
    );
    let call_id = j[1].call_id.clone().unwrap();
    assert_eq!(j[3].call_id.as_deref(), Some(call_id.as_str()));
    let value: serde_json::Value = serde_json::from_slice(&j[3].payload).unwrap();
    assert_eq!(value, serde_json::json!({"echo": {"n": 7}}));
    assert_eq!(outs[0].2.call, call_id);
    assert_eq!(pay.calls(), 1, "the tool ran more than once");
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn mcp_tool_call_is_journaled_and_delivered() {
    let (storage, name, client) = setup("mcp-tool").await;
    let server = McpTestServer::start().await;
    let mcp = McpServer::connect(server.url(), McpOptions::default())
        .await
        .unwrap();
    let amo = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    let node = Node::builder()
        .storage(node_storage())
        .tool(Arc::new(amo))
        .register::<tool_agent::ToolAgent>(AgentOptions::new(PARTITIONS).name(&name).tools(["amo"]))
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
    client
        .send_json(
            "a1",
            &tool_agent::Cmd::Run {
                tool: "amo".into(),
                n: 7,
            },
        )
        .await;
    let outs = client.outputs::<tool_agent::Event>(1, T).await;
    stop(node).await;

    let j = journal_for(&storage, &name, "a1").await;
    let effects: Vec<&Envelope> = j
        .iter()
        .filter(|e| matches!(e.kind(), Kind::ToolIntent | Kind::ToolResult))
        .collect();
    assert_eq!(
        effects.iter().map(|e| e.kind()).collect::<Vec<_>>(),
        [Kind::ToolIntent, Kind::ToolResult],
        "{:?}",
        kinds(&j)
    );
    let call_id = effects[0].call_id.clone().unwrap();
    assert_eq!(effects[1].call_id.as_deref(), Some(call_id.as_str()));
    let value: serde_json::Value = serde_json::from_slice(&effects[1].payload).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"echo": {"n": 7}, "call_id": call_id})
    );
    assert_eq!(
        outs.iter().map(|(_, _, e)| e.clone()).collect::<Vec<_>>(),
        [tool_agent::Event::Resolved {
            call_id: call_id.clone(),
            outcome: tool_agent::Outcome::Ok,
        }]
    );
    let invocations = server.invocations();
    assert_eq!(invocations.len(), 1, "{invocations:?}");
    assert_eq!(invocations[0].tool, "amo");
    assert_eq!(invocations[0].call_id, call_id);
    assert_eq!(invocations[0].idempotency_key, call_id);
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn rejected_tool_call_is_journaled_and_never_executed() {
    let (storage, name, client) = setup("tool-rejected").await;
    let lookup = Counted::new("lookup", Semantics::Idempotent);
    let pay = Counted::new("pay", Semantics::AtMostOnce);
    let node = start_caller(node_storage(), &name, &[&lookup, &pay], &["lookup"]);
    // Not on the allow-list, not registered, and arguments that fail the schema.
    let calls = [
        (
            "a1",
            call_tool("pay", serde_json::json!({"n": 1})),
            "tool_not_allowed: pay",
        ),
        (
            "a2",
            call_tool("nope", serde_json::json!({})),
            "unregistered_tool: nope",
        ),
        (
            "a3",
            call_tool("lookup", serde_json::json!({"n": "x"})),
            "invalid_arguments: ",
        ),
    ];
    for (agent, cmd, _) in &calls {
        client.send_json(agent, cmd).await;
    }
    let outs = client.outputs::<CallerOutput>(3, T).await;
    assert_eq!(outs.len(), 3);
    stop(node).await;

    for (agent, _, reason) in calls {
        let j = journal_for(&storage, &name, agent).await;
        assert_eq!(
            kinds(&j)[..4],
            [
                Kind::InputReceived,
                Kind::ToolIntent,
                Kind::InputReceived,
                Kind::ToolRejected
            ],
            "{agent}"
        );
        let journaled = j[3].reason.as_deref().unwrap();
        assert!(journaled.starts_with(reason), "{agent}: {journaled}");
        assert!(j[3].payload.is_empty());
    }
    assert_eq!((lookup.calls(), pay.calls()), (0, 0), "a rejected call ran");
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn duplicate_tool_result_is_ignored() {
    let (storage, name, client) = setup("tool-duplicate").await;
    let pay = Counted::new("pay", Semantics::AtMostOnce);
    let node = start_caller(node_storage(), &name, &[&pay], &["pay"]);
    client
        .send_json("a1", &call_tool("pay", serde_json::json!({"n": 1})))
        .await;
    assert_eq!(client.outputs::<CallerOutput>(1, T).await.len(), 1);

    let j = journal_for(&storage, &name, "a1").await;
    let call_id = j[1].call_id.clone().unwrap();
    send_tool_result(&storage, &name, "a1", &call_id, &serde_json::json!("again")).await;
    let j = await_journal_kind(&storage, &name, "a1", Kind::DuplicateResultIgnored, 1).await;
    assert_eq!(count_kind(&j, Kind::ToolResult), 1);
    let outs = client
        .outputs::<CallerOutput>(2, Duration::from_secs(5))
        .await;
    assert_eq!(outs.len(), 1, "handle saw the duplicate result");
    stop(node).await;
    assert_eq!(pay.calls(), 1);
}

#[tokio::test]
async fn result_for_a_call_never_made_is_rejected() {
    let (storage, name, client) = setup("tool-never-made").await;
    let pay = Counted::new("pay", Semantics::AtMostOnce);
    let node = start_caller(node_storage(), &name, &[&pay], &["pay"]);
    send_tool_result(&storage, &name, "a1", "a1:99", &serde_json::json!("forged")).await;
    let j = await_journal_kind(&storage, &name, "a1", Kind::ResultRejected, 1).await;
    assert_eq!(kinds(&j), [Kind::ResultRejected]);
    assert_eq!(j[0].reason.as_deref(), Some("unknown_call"));
    let outs = client
        .outputs::<CallerOutput>(1, Duration::from_secs(5))
        .await;
    assert!(outs.is_empty(), "handle saw the forged result");
    stop(node).await;
    assert_eq!(pay.calls(), 0);
}

#[tokio::test]
async fn tool_call_on_a_node_without_tools_is_rejected() {
    let (storage, name, client) = setup("tool-none").await;
    // No tools and no LLM provider.
    let node = start_caller(node_storage(), &name, &[], &[]);
    client
        .send_json("a1", &call_tool("lookup", serde_json::json!({})))
        .await;
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1, "the rejection never reached the agent");
    stop(node).await;

    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(
        kinds(&j)[..4],
        [
            Kind::InputReceived,
            Kind::ToolIntent,
            Kind::InputReceived,
            Kind::ToolRejected
        ]
    );
    assert_eq!(j[3].reason.as_deref(), Some("unregistered_tool: lookup"));
    assert_history_clean(&storage, &name).await;
}

/// A `Queryable` tool whose first call has an unknown outcome, whose status
/// function then answers "not done" (and "done" after that), and whose
/// second call waits for a permit of `gate` before it succeeds. Its timeout
/// is long enough for the gate to open well before it.
struct Rerun {
    calls: AtomicU32,
    asked: AtomicU32,
    second_started: Notify,
    gate: tokio::sync::Semaphore,
}

impl Tool for Rerun {
    fn name(&self) -> &str {
        "rerun"
    }

    fn semantics(&self) -> Semantics {
        Semantics::Queryable
    }

    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(10)
    }

    fn call<'a>(
        &'a self,
        _call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move {
            if n == 1 {
                return Err(ToolError::Ambiguous("connection reset".into()));
            }
            self.second_started.notify_one();
            let _permit = self.gate.acquire().await.unwrap();
            Ok(serde_json::json!({ "run": n }))
        })
    }

    fn status<'a>(
        &'a self,
        _call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = truso_effects::ToolStatus> + Send + 'a>> {
        let first = self.asked.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            if first {
                truso_effects::ToolStatus::NotDone
            } else {
                truso_effects::ToolStatus::Done(Ok(serde_json::json!("late")))
            }
        })
    }
}

#[tokio::test]
async fn duplicated_tool_retry_runs_the_tool_once_more_only() {
    let (storage, name, client) = setup("tool-retry-dup").await;
    let tool = Arc::new(Rerun {
        calls: AtomicU32::new(0),
        asked: AtomicU32::new(0),
        second_started: Notify::new(),
        gate: tokio::sync::Semaphore::new(0),
    });
    let node = {
        let node = Node::builder()
            .storage(node_storage())
            .tool(tool.clone())
            .register::<Caller>(AgentOptions::new(PARTITIONS).name(&name).tools(["rerun"]))
            .build()
            .unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let handle = tokio::spawn(node.run(async move {
            let _ = stopped.await;
        }));
        Running { stop, handle }
    };
    client
        .send_json("a1", &call_tool("rerun", serde_json::json!({})))
        .await;
    // Retry 1 is journaled and its run has started: the call is pending.
    timeout(T, tool.second_started.notified())
        .await
        .expect("the retry never ran");
    let j = await_journal_kind(&storage, &name, "a1", Kind::ToolRetry, 1).await;
    let call_id = j[1].call_id.clone().unwrap();

    // A second copy of the order for retry 1, as a resent send would make.
    let producer = storage.command_sink(&name).unwrap();
    producer
        .send(
            "a1",
            b"",
            &[
                (headers::KIND, headers::KIND_TOOL_RETRY),
                (headers::CALL_ID, &call_id),
                (headers::CODEC, TEXT_CODEC),
                (headers::RETRY, "1"),
            ],
        )
        .await
        .unwrap();
    await_journal_kind(&storage, &name, "a1", Kind::DuplicateResultIgnored, 1).await;
    tool.gate.add_permits(1);
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1);
    stop(node).await;

    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(count_kind(&j, Kind::ToolRetry), 1);
    assert_eq!(count_kind(&j, Kind::DuplicateResultIgnored), 1);
    assert_eq!(count_kind(&j, Kind::ToolResult), 1);
    assert_eq!(
        tool.calls.load(Ordering::SeqCst),
        2,
        "the call and its one retry"
    );
    assert_eq!(tool.asked.load(Ordering::SeqCst), 1);
    assert_history_clean(&storage, &name).await;
}

// ---- Pending tool calls at takeover -------------------------------------------

/// What the instances of a [`Takeover`] tool share, across nodes: what the
/// tool's effect is, as its status function sees it.
#[derive(Default)]
struct Effect {
    /// Calls started, on any node.
    started: AtomicU32,
    /// Calls that took effect.
    done: AtomicU32,
    /// Status questions asked.
    asked: AtomicU32,
    /// The idempotency key of each call started.
    keys: Mutex<Vec<String>>,
    /// Notified at each call started.
    called: Notify,
    /// If set, each status question waits for a permit before it reads the
    /// effect.
    status_gate: Option<Arc<tokio::sync::Semaphore>>,
}

/// A tool named `t`. The instance of the first node blocks in every call
/// until the call is dropped; the instance of the second node takes effect
/// at once. Its status function answers "done" once a call took effect,
/// "not done" before.
struct Takeover {
    semantics: Semantics,
    timeout: Duration,
    blocks: bool,
    /// Calls made through this instance.
    calls: AtomicU32,
    effect: Arc<Effect>,
}

impl Takeover {
    /// The first node's instance: blocks, and its timeout is long enough
    /// for the node to be dropped while the call still runs.
    fn blocking(semantics: Semantics, effect: &Arc<Effect>) -> Arc<Self> {
        Takeover::new(semantics, Duration::from_secs(120), true, effect)
    }

    /// The second node's instance: a timeout of 1 s keeps the wait of a
    /// `Queryable` call found pending short.
    fn working(semantics: Semantics, effect: &Arc<Effect>) -> Arc<Self> {
        Takeover::new(semantics, Duration::from_secs(1), false, effect)
    }

    fn new(
        semantics: Semantics,
        timeout: Duration,
        blocks: bool,
        effect: &Arc<Effect>,
    ) -> Arc<Self> {
        Arc::new(Takeover {
            semantics,
            timeout,
            blocks,
            calls: AtomicU32::new(0),
            effect: Arc::clone(effect),
        })
    }

    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Tool for Takeover {
    fn name(&self) -> &str {
        "t"
    }

    fn semantics(&self) -> Semantics {
        self.semantics
    }

    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }

    fn timeout(&self) -> Duration {
        self.timeout
    }

    fn call<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let effect = &self.effect;
        effect.started.fetch_add(1, Ordering::SeqCst);
        effect
            .keys
            .lock()
            .unwrap()
            .push(call.idempotency_key().to_owned());
        effect.called.notify_one();
        let blocks = self.blocks;
        Box::pin(async move {
            if blocks {
                std::future::pending::<()>().await;
            }
            let n = effect.done.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(serde_json::json!({ "done": n }))
        })
    }

    fn status<'a>(
        &'a self,
        _call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = truso_effects::ToolStatus> + Send + 'a>> {
        self.effect.asked.fetch_add(1, Ordering::SeqCst);
        let effect = &self.effect;
        Box::pin(async move {
            if let Some(gate) = &effect.status_gate {
                let _permit = gate.acquire().await.unwrap();
            }
            let done = effect.done.load(Ordering::SeqCst);
            if done > 0 {
                truso_effects::ToolStatus::Done(Ok(serde_json::json!({ "done": done })))
            } else {
                truso_effects::ToolStatus::NotDone
            }
        })
    }
}

/// Runs agent `a1`'s call of tool `t` on a first node whose instance of the
/// tool blocks, drops that node while the call runs (its intent journaled,
/// no result), and starts a second node on the same topics with an instance
/// that works. Returns the second node, both instances and the call's id.
///
/// Per-node instances with different timeouts are a test device (the first
/// node's call is dropped with its dispatcher), not a model for deployments,
/// where a tool's `timeout()` must be the same contract on every node.
async fn take_over(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    semantics: Semantics,
    effect: &Arc<Effect>,
) -> (Running, Arc<Takeover>, Arc<Takeover>, String) {
    take_over_with(storage, name, client, semantics, effect, |_| async {}).await
}

/// [`take_over`], running `before_second` with the call's id before the
/// second node starts.
async fn take_over_with<F: Future<Output = ()>>(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &CommandClient,
    semantics: Semantics,
    effect: &Arc<Effect>,
    before_second: impl FnOnce(String) -> F,
) -> (Running, Arc<Takeover>, Arc<Takeover>, String) {
    let first = Takeover::blocking(semantics, effect);
    let node = start_caller_with(
        node_storage(),
        name,
        [Arc::clone(&first) as Arc<dyn Tool>],
        &["t"],
    );
    client
        .send_json("a1", &call_tool("t", serde_json::json!({"n": 1})))
        .await;
    timeout(T, effect.called.notified())
        .await
        .expect("the first node never called the tool");
    stop(node).await;
    let j = journal_for(storage, name, "a1").await;
    assert_eq!(kinds(&j), [Kind::InputReceived, Kind::ToolIntent]);
    let call_id = j[1].call_id.clone().unwrap();
    before_second(call_id.clone()).await;

    let second = Takeover::working(semantics, effect);
    let node = start_caller_with(
        node_storage(),
        name,
        [Arc::clone(&second) as Arc<dyn Tool>],
        &["t"],
    );
    (node, first, second, call_id)
}

#[tokio::test]
async fn idempotent_call_runs_again_after_takeover() {
    let (storage, name, client) = setup("takeover-idem").await;
    let effect = Arc::new(Effect::default());
    let (node, first, second, call_id) =
        take_over(&storage, &name, &client, Semantics::Idempotent, &effect).await;
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.call, call_id);
    assert_eq!(outs[0].2.outcome, r#"Ok(Object {"done": Number(1)})"#);
    stop(node).await;

    assert_eq!((first.calls(), second.calls()), (1, 1));
    assert_eq!(effect.done.load(Ordering::SeqCst), 1);
    let keys = effect.keys.lock().unwrap().clone();
    assert_eq!(keys, [call_id.clone(), call_id], "not the same key");
    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(count_kind(&j, Kind::ToolResult), 1);
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn at_most_once_call_is_unknown_after_takeover() {
    let (storage, name, client) = setup("takeover-amo").await;
    let effect = Arc::new(Effect::default());
    let (node, first, second, call_id) =
        take_over(&storage, &name, &client, Semantics::AtMostOnce, &effect).await;
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.call, call_id);
    assert_eq!(outs[0].2.outcome, r#"Unknown("owner_changed")"#);
    // Nothing more follows.
    let outs = client
        .outputs::<CallerOutput>(2, Duration::from_secs(5))
        .await;
    assert_eq!(outs.len(), 1);
    stop(node).await;

    assert!(effect.started.load(Ordering::SeqCst) <= 1);
    assert_eq!(second.calls(), 0, "the new owner called the tool");
    assert_eq!(first.calls(), 1);
    assert_eq!(effect.asked.load(Ordering::SeqCst), 0);
    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(count_kind(&j, Kind::ToolUnknown), 1);
    let unknown = j.iter().find(|e| e.kind() == Kind::ToolUnknown).unwrap();
    assert_eq!(unknown.reason.as_deref(), Some("owner_changed"));
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn queryable_call_not_done_is_retried_once_after_takeover() {
    let (storage, name, client) = setup("takeover-query").await;
    let effect = Arc::new(Effect::default());
    let (node, first, second, call_id) =
        take_over(&storage, &name, &client, Semantics::Queryable, &effect).await;
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.call, call_id);
    assert_eq!(outs[0].2.outcome, r#"Ok(Object {"done": Number(1)})"#);
    stop(node).await;

    assert_eq!(effect.done.load(Ordering::SeqCst), 1, "the effect twice");
    // The dropped call, and the run the `tool_retry` ordered.
    assert_eq!((first.calls(), second.calls()), (1, 1));
    assert_eq!(effect.asked.load(Ordering::SeqCst), 1);
    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(count_kind(&j, Kind::ToolRetry), 1);
    assert_eq!(count_kind(&j, Kind::ToolResult), 1);
    assert_eq!(count_kind(&j, Kind::DuplicateResultIgnored), 0);
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn late_result_after_unknown_reaches_handle() {
    let (storage, name, client) = setup("takeover-late").await;
    let effect = Arc::new(Effect::default());
    let (node, _first, second, call_id) =
        take_over(&storage, &name, &client, Semantics::AtMostOnce, &effect).await;
    await_journal_kind(&storage, &name, "a1", Kind::ToolUnknown, 1).await;
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.call, call_id);
    assert_eq!(outs[0].2.outcome, r#"Unknown("owner_changed")"#);

    send_tool_result(&storage, &name, "a1", &call_id, &serde_json::json!("paid")).await;
    let outs = client.outputs::<CallerOutput>(2, T).await;
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[1].2.call, call_id);
    assert_eq!(outs[1].2.outcome, r#"late Ok(String("paid"))"#);

    send_tool_result(&storage, &name, "a1", &call_id, &serde_json::json!("again")).await;
    let j = await_journal_kind(&storage, &name, "a1", Kind::DuplicateResultIgnored, 1).await;
    assert_eq!(count_kind(&j, Kind::LateResult), 1);
    let outs = client
        .outputs::<CallerOutput>(3, Duration::from_secs(5))
        .await;
    assert_eq!(outs.len(), 2, "handle saw the second result");
    stop(node).await;
    assert_eq!(second.calls(), 0);
    assert_history_clean(&storage, &name).await;
}

#[tokio::test]
async fn stale_tool_retry_from_the_previous_owner_does_not_strand_the_call() {
    let (storage, name, client) = setup("takeover-stale-retry").await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let effect = Arc::new(Effect {
        status_gate: Some(Arc::clone(&gate)),
        ..Effect::default()
    });
    // The previous owner's order for retry 1, produced but not yet journaled
    // when it lost the partition.
    let stale_order = |call_id: String| {
        let storage = storage.clone();
        let name = name.clone();
        async move {
            let producer = storage.command_sink(&name).unwrap();
            producer
                .send(
                    "a1",
                    b"",
                    &[
                        (headers::KIND, headers::KIND_TOOL_RETRY),
                        (headers::CALL_ID, &call_id),
                        (headers::CODEC, TEXT_CODEC),
                        (headers::RETRY, "1"),
                    ],
                )
                .await
                .unwrap();
        }
    };
    let (node, first, second, call_id) = take_over_with(
        &storage,
        &name,
        &client,
        Semantics::Queryable,
        &effect,
        stale_order,
    )
    .await;
    // What orders the stale `ToolRetry` 1 before the recovery's status
    // answer: the status function answers only once the test has read that
    // record in the journal. The node dispatches (and refuses) its run in
    // the same task, straight after the commit returns; the test sees the
    // record only afterwards, through a fetch of its own consumer.
    // A status question that times out on the gate counts as unknown and is
    // asked again, so the number of questions is not fixed.
    //
    // Residual order race, not closed by this test: the record is readable
    // (read_committed) once the broker has written the commit markers, which
    // can be before the node's commit call returns, and the node writes its
    // store between that return and the dispatch. If the test read the
    // record, released the gate, and the recovery got `NotDone` and released
    // its claim, all before the node dispatched retry 1, the recovery would
    // order retry 1 (journaled as a duplicate) and the node would run retry
    // 1 itself: the call is still resolved and run once more, but the
    // counts below (two `ToolRetry`, no duplicate) would differ. The test's
    // own fetch takes far longer than the node's remaining in-memory work,
    // so this is not seen in practice; the assertions are left exact.
    await_journal_kind(&storage, &name, "a1", Kind::ToolRetry, 1).await;
    gate.add_permits(64);
    let outs = client.outputs::<CallerOutput>(1, T).await;
    assert_eq!(outs.len(), 1, "the call was stranded");
    assert_eq!(outs[0].2.call, call_id);
    assert_eq!(outs[0].2.outcome, r#"Ok(Object {"done": Number(1)})"#);
    stop(node).await;

    // Two calls in all: the intent's run on the first node (dropped with it)
    // and the run of retry 2. Retry 1 was journaled while the recovery held
    // the call, so its run was refused and nobody executed it.
    assert_eq!(effect.started.load(Ordering::SeqCst), 2);
    assert_eq!((first.calls(), second.calls()), (1, 1));
    assert_eq!(effect.done.load(Ordering::SeqCst), 1);
    assert!(effect.asked.load(Ordering::SeqCst) >= 1);
    let j = journal_for(&storage, &name, "a1").await;
    assert_eq!(count_kind(&j, Kind::ToolRetry), 2);
    assert_eq!(count_kind(&j, Kind::ToolResult), 1);
    assert_eq!(count_kind(&j, Kind::DuplicateResultIgnored), 0);
    assert_history_clean(&storage, &name).await;
}
