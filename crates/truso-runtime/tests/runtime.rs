//! Integration tests for the node's processing loop against a real Apache Kafka broker.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use counter::{Cmd, Counter, Output};
use echo_llm::EchoLlm;
use tokio::sync::{Notify, OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_core::{AgentCell, Envelope, Kind, LlmRequest, TEXT_CODEC, apply_journal};
use truso_effects::{FakeLlm, LlmError, LlmProvider, LlmResponse};
use truso_journal::{
    CommandProducer, JournalError, JournalReader, KafkaConfig, ensure_topics, headers,
    partition_for,
};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_testkit::{CommandClient, KafkaFixture};

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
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

/// Creates the topics, so commands sent before the node starts do not auto-create them.
async fn setup(prefix: &str) -> (KafkaConfig, String, CommandClient) {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name(prefix));
    ensure_topics(&cfg, &name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(cfg.clone(), &name);
    (cfg, name, client)
}

fn start(cfg: &KafkaConfig, name: &str) -> Running {
    let node = Node::builder()
        .kafka(cfg.clone())
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(name))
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
async fn read_all_journal(cfg: &KafkaConfig, name: &str, partitions: i32) -> Vec<Envelope> {
    let mut all = Vec::new();
    for p in 0..partitions {
        let records = timeout(T, JournalReader::read_partition(cfg, name, p, 0))
            .await
            .expect("journal read did not reach the end")
            .unwrap();
        all.extend(records.into_iter().map(|(_, env)| env));
    }
    all
}

/// Every committed output of the agent type, decoded, read to the end of each partition.
async fn read_all_outputs(
    cfg: &KafkaConfig,
    name: &str,
    partitions: i32,
) -> Vec<(String, u64, Output)> {
    let mut all = Vec::new();
    for p in 0..partitions {
        let outs = timeout(T, JournalReader::read_outputs(cfg, name, p))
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
    let (cfg, name, client) = setup("process").await;
    let node = start(&cfg, &name);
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
    let (cfg, name, client) = setup("recover").await;
    let node = start(&cfg, &name);
    for _ in 0..5 {
        client.send_json("a1", &add(1)).await;
    }
    assert_eq!(client.outputs::<Output>(5, T).await.len(), 5);
    stop(node).await;

    let node = start(&cfg, &name);
    client.send_json("a1", &add(1)).await;
    let outs = client.outputs::<Output>(6, T).await;
    assert_eq!(outs.len(), 6);
    assert_eq!(last_value(&outs, "a1"), 6);
    stop(node).await;
}

#[tokio::test]
async fn restart_does_not_reprocess_committed_commands() {
    let (cfg, name, client) = setup("no-reprocess").await;
    let node = start(&cfg, &name);
    for _ in 0..5 {
        client.send_json("a1", &add(1)).await;
    }
    assert_eq!(client.outputs::<Output>(5, T).await.len(), 5);
    stop(node).await;

    // One more command after the restart: its output proves the node is live
    // and has processed everything it is going to before it stops.
    let node = start(&cfg, &name);
    client.send_json("a1", &add(1)).await;
    let outs = client.outputs::<Output>(6, T).await;
    assert_eq!(outs.len(), 6);
    stop(node).await;

    // Read to the end: a reprocessed command would add an output and an input
    // record, and would push the last value past 6.
    let outs = read_all_outputs(&cfg, &name, PARTITIONS).await;
    assert_eq!(outs.len(), 6, "committed commands were processed again");
    assert_eq!(last_value(&outs, "a1"), 6);
    let journal = read_all_journal(&cfg, &name, PARTITIONS).await;
    assert_eq!(count_kind(&journal, Kind::InputReceived), 6);
}

#[tokio::test]
async fn poison_command_is_rejected_and_loop_continues() {
    let (cfg, name, client) = setup("poison").await;
    let node = start(&cfg, &name);
    client.send_json("a1", &add(1)).await;
    client.send_raw("a1", b"not json").await;
    client.send_json("a1", &add(1)).await;
    let outs = client.outputs::<Output>(2, T).await;
    assert_eq!(outs.len(), 2);
    assert_eq!(last_value(&outs, "a1"), 2);
    stop(node).await;
    let journal = read_all_journal(&cfg, &name, PARTITIONS).await;
    assert_eq!(count_kind(&journal, Kind::InputRejected), 1);
}

#[tokio::test]
async fn journal_seq_is_contiguous_per_agent() {
    let (cfg, name, client) = setup("contiguous").await;
    let node = start(&cfg, &name);
    let agents = ["c1", "c2", "c3", "c4", "c5"];
    for i in 0..6 {
        for a in agents {
            client.send_json(a, &add(i)).await;
        }
        client
            .send_raw(agents[i as usize % agents.len()], b"{")
            .await;
    }
    assert_eq!(client.outputs::<Output>(30, T).await.len(), 30);
    stop(node).await;

    let journal = read_all_journal(&cfg, &name, PARTITIONS).await;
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
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("mismatch"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    let node = Node::builder()
        .kafka(cfg)
        .register::<Counter>(AgentOptions::new(8).name(name.as_str()))
        .build()
        .unwrap();
    let res = timeout(T, node.run(std::future::pending()))
        .await
        .expect("run did not fail");
    assert!(
        matches!(
            res,
            Err(RuntimeError::Journal(
                JournalError::PartitionMismatch { .. }
            ))
        ),
        "{res:?}"
    );
}

#[tokio::test]
async fn graceful_shutdown_leaves_no_open_transaction() {
    const PER_AGENT: i64 = 40;
    let agents = ["g1", "g2", "g3"];
    let (cfg, name, client) = setup("shutdown").await;
    let node = start(&cfg, &name);
    let sender = {
        let client = CommandClient::new(cfg.clone(), &name);
        tokio::spawn(async move {
            for _ in 0..PER_AGENT {
                for a in agents {
                    client.send_json(a, &add(1)).await;
                }
            }
        })
    };
    // Stop while commands are still arriving.
    assert_eq!(client.outputs::<Output>(5, T).await.len(), 5);
    stop(node).await;
    sender.await.unwrap();

    // read_committed reads stop at the first open transaction; reaching the end proves there is none.
    let journal = read_all_journal(&cfg, &name, PARTITIONS).await;
    assert!(count_kind(&journal, Kind::InputReceived) < agents.len() * PER_AGENT as usize);

    let node = start(&cfg, &name);
    let total = agents.len() * PER_AGENT as usize;
    let outs = client.outputs::<Output>(total, T).await;
    assert_eq!(outs.len(), total);
    // A command processed twice would push its agent's value past PER_AGENT.
    for a in agents {
        assert_eq!(last_value(&outs, a), PER_AGENT);
    }
    stop(node).await;
}

// ---- LLM effects -----------------------------------------------------------

/// Starts a node running `EchoLlm` as agent type `name` with `llm` as its provider.
fn start_llm(cfg: &KafkaConfig, name: &str, llm: Arc<dyn LlmProvider>) -> Running {
    let node = Node::builder()
        .kafka(cfg.clone())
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
async fn journal_for(cfg: &KafkaConfig, name: &str, agent: &str) -> Vec<Envelope> {
    let p = partition_for(agent, PARTITIONS);
    let records = timeout(T, JournalReader::read_partition(cfg, name, p, 0))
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
    cfg: &KafkaConfig,
    name: &str,
    agent: &str,
    kind: Kind,
    n: usize,
) -> Vec<Envelope> {
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let j = journal_for(cfg, name, agent).await;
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
async fn echo_state(cfg: &KafkaConfig, name: &str, agent: &str) -> AgentCell<EchoLlm> {
    let mut cell = AgentCell::default();
    for env in journal_for(cfg, name, agent).await {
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
    ) -> Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>> {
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
    ) -> Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>> {
        Box::pin(async { Err(LlmError::Permanent("bad request".into())) })
    }
}

#[tokio::test]
async fn failed_llm_call_is_journaled_and_delivered() {
    let (cfg, name, client) = setup("llm-failed").await;
    let node = start_llm(&cfg, &name, Arc::new(Broken));
    client.send_json("chat-1", &ask("hi")).await;
    let outs = client.outputs::<echo_llm::FailedOutput>(1, T).await;
    assert_eq!(outs.len(), 1, "the failure never reached the agent");
    stop(node).await;

    let j = journal_for(&cfg, &name, "chat-1").await;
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
    let cell = echo_state(&cfg, &name, "chat-1").await;
    assert!(
        cell.pending_calls.is_empty(),
        "the failed call is still pending"
    );
}

#[tokio::test]
async fn llm_intent_and_result_are_journaled() {
    let (cfg, name, client) = setup("llm-journal").await;
    let node = start_llm(&cfg, &name, Arc::new(FakeLlm::new()));
    client.send_json("chat-1", &ask("hi")).await;
    let outs = client.outputs::<echo_llm::Output>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.answer, "echo: hi");
    stop(node).await;
    let j = journal_for(&cfg, &name, "chat-1").await;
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
    assert!(
        j[2].payload.is_empty(),
        "the result text is journaled twice"
    );
    assert_eq!(j[3].payload, b"echo: hi");
}

#[tokio::test]
async fn replay_does_not_call_the_llm_again() {
    let (cfg, name, client) = setup("llm-replay").await;
    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(&cfg, &name, llm.clone());
    client.send_json("chat-1", &ask("hi")).await;
    assert_eq!(client.outputs::<echo_llm::Output>(1, T).await.len(), 1);
    assert_eq!(llm.calls(), 1);
    stop(node).await;

    // A fresh provider for the restarted node: a second Ask, answered, proves
    // the node is live and past recovery; only that one call may reach it.
    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(&cfg, &name, llm.clone());
    client.send_json("chat-1", &ask("again")).await;
    let outs = client.outputs::<echo_llm::Output>(2, T).await;
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[1].2.answer, "echo: again");
    stop(node).await;
    assert_eq!(llm.calls(), 1, "a call with a journaled result ran again");
}

#[tokio::test]
async fn pending_call_is_redispatched_after_restart_and_handled_once() {
    let (cfg, name, client) = setup("llm-pending").await;
    let stalled = Arc::new(Stalled {
        started: Notify::new(),
    });
    let node = start_llm(&cfg, &name, stalled.clone());
    client.send_json("chat-1", &ask("hi")).await;
    timeout(T, stalled.started.notified())
        .await
        .expect("the LLM call was never started");
    stop(node).await;
    let pending = echo_state(&cfg, &name, "chat-1").await;
    assert_eq!(pending.pending_calls.len(), 1);

    let llm = Arc::new(FakeLlm::new());
    let node = start_llm(&cfg, &name, llm.clone());
    let outs = client.outputs::<echo_llm::Output>(1, T).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].2.answer, "echo: hi");
    stop(node).await;

    assert_eq!(llm.calls(), 1);
    let cell = echo_state(&cfg, &name, "chat-1").await;
    assert_eq!(cell.state.answers.len(), 1);
    assert!(cell.pending_calls.is_empty());
    let j = journal_for(&cfg, &name, "chat-1").await;
    assert_eq!(count_kind(&j, Kind::LlmResult), 1);
}

#[tokio::test]
async fn duplicate_result_is_journaled_as_ignored() {
    let (cfg, name, client) = setup("llm-duplicate").await;
    let node = start_llm(&cfg, &name, Arc::new(FakeLlm::new()));
    client.send_json("chat-1", &ask("hi")).await;
    assert_eq!(client.outputs::<echo_llm::Output>(1, T).await.len(), 1);

    let j = journal_for(&cfg, &name, "chat-1").await;
    let intent = j.iter().find(|e| e.kind() == Kind::LlmIntent).unwrap();
    let call_id = intent.call_id.clone().unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    producer
        .send(
            "chat-1",
            b"echo: hi",
            &[
                (headers::KIND, headers::KIND_LLM_RESULT),
                (headers::CALL_ID, &call_id),
                (headers::CODEC, TEXT_CODEC),
            ],
        )
        .await
        .unwrap();

    let j = await_journal_kind(&cfg, &name, "chat-1", Kind::DuplicateResultIgnored, 1).await;
    assert_eq!(count_kind(&j, Kind::DuplicateResultIgnored), 1);
    assert_eq!(count_kind(&j, Kind::LlmResult), 1);
    let outs = client
        .outputs::<echo_llm::Output>(2, Duration::from_secs(5))
        .await;
    assert_eq!(outs.len(), 1, "the duplicate result emitted an output");
    stop(node).await;
}

#[tokio::test]
async fn llm_result_goes_to_the_partition_of_its_intent() {
    let (cfg, name, client) = setup("llm-placement").await;
    let node = start_llm(&cfg, &name, Arc::new(FakeLlm::new()));
    // A command produced with another partitioner: not where murmur2 puts the key.
    let agent = "chat-1";
    let placed = (partition_for(agent, PARTITIONS) + 1) % PARTITIONS;
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let payload = serde_json::to_vec(&ask("hi")).unwrap();
    let (partition, _) = producer
        .send_to_partition(placed, agent, &payload, &[])
        .await
        .unwrap();
    assert_eq!(partition, placed);

    let outs = client.outputs::<echo_llm::Output>(1, T).await;
    assert_eq!(outs.len(), 1, "the agent never got its answer");
    assert_eq!(outs[0].2.answer, "echo: hi");
    stop(node).await;

    let records = timeout(T, JournalReader::read_partition(&cfg, &name, placed, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    let mut cell = AgentCell::<EchoLlm>::default();
    let mut journal = Vec::new();
    for (_, env) in records.into_iter().filter(|(_, e)| e.agent_id == agent) {
        apply_journal(&mut cell, &env).unwrap();
        journal.push(env);
    }
    assert_eq!(count_kind(&journal, Kind::LlmResult), 1);
    assert_eq!(count_kind(&journal, Kind::OutputEmitted), 1);
    assert!(cell.pending_calls.is_empty(), "the call is still pending");
    let all = read_all_journal(&cfg, &name, PARTITIONS).await;
    assert_eq!(count_kind(&all, Kind::DuplicateResultIgnored), 0);
}
