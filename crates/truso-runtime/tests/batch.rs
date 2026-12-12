//! Batched transactions against a real Apache Kafka broker: several commands
//! of one partition commit in one transaction, a poison command in a batch
//! is dead-lettered without affecting the rest, a batch whose partition
//! moves is processed once, and slow steps are counted.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use counter::{Cmd, Counter, Output};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use serde::{Deserialize, Serialize};
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use truso_core::{Agent, Ctx, Decision, Input};
use truso_journal::{
    CommandProducer, DeadReason, DeadRecord, JournalReader, KafkaConfig, ensure_topics,
    partition_for,
};
use truso_runtime::{AgentOptions, BatchOptions, Node, RuntimeError};
use truso_testkit::{AgentHarness, CommandClient, JournalChecker, KafkaFixture, ManualClock};

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
}

/// Partition count of every agent type in these tests.
const PARTITIONS: i32 = 4;
/// Upper bound on any wait for a node or the broker. Rebalances wait for
/// every member to rejoin.
const T: Duration = Duration::from_secs(120);
/// The batching every test runs with.
const BATCH: BatchOptions = BatchOptions {
    max_commands: 16,
    max_wait: Duration::from_millis(20),
};

/// Creates the topics, so commands sent before a node starts do not
/// auto-create them, with a 6 s group session timeout (the broker's minimum).
async fn setup(prefix: &str) -> (KafkaConfig, String, CommandClient) {
    setup_with(prefix, PARTITIONS).await
}

/// [`setup`] with `partitions` partitions.
async fn setup_with(prefix: &str, partitions: i32) -> (KafkaConfig, String, CommandClient) {
    let k = kafka().await;
    let mut cfg = k.config();
    cfg.overrides
        .push(("session.timeout.ms".into(), "6000".into()));
    let name = k.unique_name(prefix);
    ensure_topics(&cfg, &name, partitions).await.unwrap();
    let client = CommandClient::new(cfg.clone(), &name);
    (cfg, name, client)
}

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

impl Running {
    /// Asks the node to stop and waits until it has.
    async fn stop(self) {
        self.stop.send(()).unwrap();
        timeout(T, self.handle)
            .await
            .expect("node did not stop")
            .unwrap()
            .unwrap();
    }
}

/// Starts node `node_id` running agent `A` as agent type `name` with
/// `opts` and, if given, `clock`.
fn start_with<A: Agent>(
    cfg: &KafkaConfig,
    name: &str,
    node_id: &str,
    opts: AgentOptions,
    clock: Option<ManualClock>,
) -> Running {
    let mut builder = Node::builder()
        .kafka(cfg.clone())
        .node_id(node_id)
        .register::<A>(opts.name(name));
    if let Some(clock) = clock {
        builder = builder.clock(clock);
    }
    let node = builder.build().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

/// Starts node `node_id` running the counter as agent type `name`, batching on.
fn start(cfg: &KafkaConfig, name: &str, node_id: &str) -> Running {
    let opts = AgentOptions::new(PARTITIONS).batch(BATCH);
    start_with::<Counter>(cfg, name, node_id, opts, None)
}

/// One `transaction committed` line of the runner.
#[derive(Clone, Debug, Default)]
struct Committed {
    commands: u64,
    dead: u64,
}

/// The `transaction committed` lines per agent type, read from the
/// runner's debug log through a layer of the global subscriber.
#[derive(Clone, Default)]
struct Commits(Arc<Mutex<BTreeMap<String, Vec<Committed>>>>);

impl Commits {
    /// The process-wide instance, installed as the global subscriber's only layer.
    fn global() -> &'static Commits {
        static GLOBAL: OnceLock<Commits> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let commits = Commits::default();
            let subscriber = tracing_subscriber::registry().with(commits.clone());
            tracing::subscriber::set_global_default(subscriber).expect("set global subscriber");
            commits
        })
    }

    /// The transactions of agent type `name` committed so far.
    fn of(&self, name: &str) -> Vec<Committed> {
        self.0
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .unwrap_or_default()
    }
}

/// The fields of one log line that [`Commits`] reads.
#[derive(Default)]
struct LogLine {
    message: String,
    agent_type: Option<String>,
    committed: Committed,
}

impl Visit for LogLine {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "agent_type" {
            self.agent_type = Some(value.to_owned());
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "commands" => self.committed.commands = value,
            "dead" => self.committed.dead = value,
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Commits {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut line = LogLine::default();
        event.record(&mut line);
        if line.message != "transaction committed" {
            return;
        }
        let agent_type = line.agent_type.expect("committed line without agent_type");
        let mut map = self.0.lock().unwrap();
        map.entry(agent_type).or_default().push(line.committed);
    }
}

async fn assert_history_clean(cfg: &KafkaConfig, name: &str) {
    assert_history_clean_with(cfg, name, PARTITIONS).await;
}

async fn assert_history_clean_with(cfg: &KafkaConfig, name: &str, partitions: i32) {
    timeout(T, JournalChecker::check(cfg, name, partitions))
        .await
        .expect("check did not finish")
        .unwrap()
        .assert_clean();
}

/// Each counter agent's last value, from every committed output, read to the end.
async fn final_values(cfg: &KafkaConfig, name: &str) -> (usize, BTreeMap<String, i64>) {
    let mut last: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    let mut count = 0;
    for p in 0..PARTITIONS {
        for o in JournalReader::read_outputs(cfg, name, p).await.unwrap() {
            let out: Output = serde_json::from_slice(&o.payload).unwrap();
            count += 1;
            let entry = last.entry(o.agent_id).or_insert((0, 0));
            if o.seq > entry.0 {
                *entry = (o.seq, out.value);
            }
        }
    }
    (count, last.into_iter().map(|(a, (_, v))| (a, v)).collect())
}

/// Waits until `n` records are dead-lettered, and returns them.
async fn await_dead(cfg: &KafkaConfig, name: &str, n: usize) -> Vec<DeadRecord> {
    timeout(T, async {
        loop {
            let dead = JournalReader::read_dead(cfg, name).await.unwrap();
            if dead.len() >= n {
                return dead;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("dead records did not arrive")
}

#[tokio::test]
async fn batch_commits_several_commands_in_one_transaction() {
    let commits = Commits::global();
    let (cfg, name, client) = setup("batch-several").await;
    for _ in 0..64 {
        client.send_json("a", &Cmd::Add { amount: 1 }).await;
    }
    let node = start(&cfg, &name, "node-1");
    let outs = client.outputs::<Output>(64, T).await;
    assert_eq!(outs.len(), 64);
    node.stop().await;

    let committed = commits.of(&name);
    let commands: u64 = committed.iter().map(|c| c.commands).sum();
    assert_eq!(commands, 64, "{committed:?}");
    assert!(
        committed.len() < 64,
        "{} transactions for 64 commands",
        committed.len()
    );
    assert!(committed.iter().all(|c| c.commands <= 16), "{committed:?}");
    let (count, finals) = final_values(&cfg, &name).await;
    assert_eq!(count, 64);
    assert_eq!(finals, BTreeMap::from([("a".to_owned(), 64)]));
    assert_history_clean(&cfg, &name).await;
}

#[tokio::test]
async fn poison_command_in_a_batch() {
    let (cfg, name, client) = setup("batch-poison").await;
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let p = partition_for("a", PARTITIONS);
    let mut keyless = None;
    for n in 1..=8 {
        if n == 5 {
            let payload = br#"{"Add":{"amount":5}}"#;
            let (_, offset) = producer.send_raw(p, None, payload, &[]).await.unwrap();
            keyless = Some(offset);
        } else {
            client.send_json("a", &Cmd::Add { amount: n }).await;
        }
    }
    let node = start(&cfg, &name, "node-1");
    let outs = client.outputs::<Output>(7, T).await;
    assert_eq!(outs.len(), 7);
    let dead = await_dead(&cfg, &name, 1).await;
    node.stop().await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::NoKey);
    assert_eq!((dead[0].partition, Some(dead[0].offset)), (p, keyless));
    let (count, finals) = final_values(&cfg, &name).await;
    assert_eq!(count, 7);
    assert_eq!(finals, BTreeMap::from([("a".to_owned(), 36 - 5)]));
    let committed = JournalReader::committed_offsets(&cfg, &name, PARTITIONS)
        .await
        .unwrap();
    assert_eq!(committed[p as usize], keyless.map(|k| k + 4));
    assert_history_clean(&cfg, &name).await;
}

#[tokio::test]
async fn misplaced_command_shares_its_batch_transaction() {
    let commits = Commits::global();
    let (cfg, name, client) = setup("batch-misplaced").await;
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let p = partition_for("a", PARTITIONS);
    let elsewhere = (0..)
        .map(|i| format!("b{i}"))
        .find(|id| partition_for(id, PARTITIONS) != p)
        .unwrap();
    for n in 1..=8 {
        if n == 5 {
            let payload = serde_json::to_vec(&Cmd::Add { amount: 100 }).unwrap();
            producer
                .send_to_partition(p, &elsewhere, &payload, &[])
                .await
                .unwrap();
        } else {
            client.send_json("a", &Cmd::Add { amount: n }).await;
        }
    }
    let node = start(&cfg, &name, "node-1");
    assert_eq!(client.outputs::<Output>(7, T).await.len(), 7);
    let dead = await_dead(&cfg, &name, 1).await;
    node.stop().await;

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::Misplaced);
    // All 8 were fetched before the node started: the misplaced one was
    // dead-lettered in a transaction that also held steps.
    let committed = commits.of(&name);
    assert!(
        committed.iter().any(|c| c.dead == 1 && c.commands > 1),
        "{committed:?}"
    );
    let (_, finals) = final_values(&cfg, &name).await;
    assert_eq!(finals, BTreeMap::from([("a".to_owned(), 36 - 5)]));
    assert_history_clean(&cfg, &name).await;
}

#[tokio::test]
async fn revoked_batch_is_processed_once_by_the_new_owner() {
    const AGENTS: usize = 40;
    const COMMANDS: usize = 400;
    let (cfg, name, client) = setup("batch-revoke").await;
    let mut reference: BTreeMap<String, AgentHarness<Counter>> = BTreeMap::new();
    let node1 = start(&cfg, &name, "node-1");
    let mut node2 = None;
    for n in 0..COMMANDS {
        if n == COMMANDS / 4 {
            // Joins while commands keep arriving: partitions move under
            // batches being collected and committed.
            node2 = Some(start(&cfg, &name, "node-2"));
        }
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
    assert_eq!(client.outputs::<Output>(COMMANDS, T).await.len(), COMMANDS);
    node1.stop().await;
    node2.expect("node 2 started").stop().await;

    assert_history_clean(&cfg, &name).await;
    let (count, finals) = final_values(&cfg, &name).await;
    assert_eq!(
        count, COMMANDS,
        "an output is missing or was committed twice"
    );
    let expected: BTreeMap<String, i64> = reference
        .iter()
        .map(|(a, h)| (a.clone(), h.state().value))
        .collect();
    assert_eq!(finals, expected);
}

#[tokio::test]
async fn interleaved_stream_is_batched() {
    const PARTS: i32 = 8;
    const AGENTS: usize = 200;
    const COMMANDS: usize = 1_600;
    let commits = Commits::global();
    let (cfg, name, client) = setup_with("batch-interleaved", PARTS).await;
    let node = start_with::<Counter>(
        &cfg,
        &name,
        "node-1",
        AgentOptions::new(PARTS).batch(BATCH),
        None,
    );
    let agents: Vec<String> = (0..AGENTS).map(|i| format!("acct-{i}")).collect();
    let mut sent: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    // One command per partition, sent and processed before the stream, so
    // the stream does not pile up while the node opens its partitions.
    let mut warm = vec![false; PARTS as usize];
    for agent in &agents {
        let p = partition_for(agent, PARTS) as usize;
        if !warm[p] {
            warm[p] = true;
            client.send_json(agent, &Cmd::Add { amount: 1 }).await;
            sent.entry(agent).or_default().push(1);
        }
    }
    assert!(warm.iter().all(|w| *w), "agents cover every partition");
    let warmup = PARTS as usize;
    assert_eq!(client.outputs::<Output>(warmup, T).await.len(), warmup);

    // The stream, in rounds: each round sends one command to an agent of
    // every partition at once and waits for them to be acknowledged, so
    // the commands of all partitions arrive interleaved, faster than one
    // transaction per command would take them. Rounds are sequential, so
    // each agent's commands are sent in order.
    let client = Arc::new(client);
    let mut by_partition: Vec<Vec<&str>> = vec![Vec::new(); PARTS as usize];
    for agent in &agents {
        by_partition[partition_for(agent, PARTS) as usize].push(agent);
    }
    for round in 0..COMMANDS / PARTS as usize {
        let mut sends = tokio::task::JoinSet::new();
        for agents in &by_partition {
            let agent = agents[round % agents.len()];
            let amount = (round % 7) as i64 + 1;
            sent.entry(agent).or_default().push(amount);
            let (client, agent) = (Arc::clone(&client), agent.to_owned());
            sends.spawn(async move { client.send_json(&agent, &Cmd::Add { amount }).await });
        }
        sends.join_all().await;
    }
    let total = warmup + COMMANDS;
    let outs = client.outputs::<Output>(total, T).await;
    assert_eq!(outs.len(), total);
    node.stop().await;

    // Each agent's outputs, in the order committed, are the running sums
    // of its commands in the order sent: none lost, repeated or reordered.
    let mut seen: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    for (agent, _, out) in &outs {
        seen.entry(agent.as_str()).or_default().push(out.value);
    }
    let expected: BTreeMap<&str, Vec<i64>> = sent
        .iter()
        .map(|(agent, amounts)| {
            let sums = amounts
                .iter()
                .scan(0, |sum, a| {
                    *sum += a;
                    Some(*sum)
                })
                .collect();
            (*agent, sums)
        })
        .collect();
    assert_eq!(seen, expected);
    assert_history_clean_with(&cfg, &name, PARTS).await;

    let committed = commits.of(&name);
    let commands: u64 = committed.iter().map(|c| c.commands).sum();
    assert_eq!(commands, total as u64);
    let average = commands as f64 / committed.len() as f64;
    assert!(
        average >= 4.0,
        "{} transactions for {commands} commands: {average:.2} commands each",
        committed.len()
    );
}

/// The clock of the slow agent's node; its `handle` moves it forward.
static SLOW_CLOCK: OnceLock<ManualClock> = OnceLock::new();

/// An agent whose `handle` takes 5 ms of the node's manual clock.
struct Slow;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct SlowState;

impl Agent for Slow {
    const TYPE: &'static str = "slow";
    type State = SlowState;
    type Command = ();
    type Event = ();

    fn handle(_state: &SlowState, _input: Input<()>, ctx: &mut Ctx) -> Decision<()> {
        SLOW_CLOCK
            .get()
            .expect("slow clock set")
            .advance(Duration::from_millis(5));
        ctx.emit(&());
        Decision::Accept(vec![()])
    }

    fn apply(_state: &mut SlowState, _event: &()) {}
}

// Current-thread runtime: the node's tasks run on this thread, where the
// local recorder is installed.
#[tokio::test]
async fn slow_handle_is_counted() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = SLOW_CLOCK.get_or_init(ManualClock::new).clone();
    let (cfg, name, client) = setup("batch-slow").await;
    // Batching off: an open batch closes when the node's clock passes its
    // deadline, and this clock moves only in `handle`.
    let opts = AgentOptions::new(PARTITIONS)
        .batch(BatchOptions {
            max_commands: 1,
            max_wait: Duration::ZERO,
        })
        .slow_handle(Duration::from_millis(1));
    let node = start_with::<Slow>(&cfg, &name, "node-1", opts, Some(clock));
    client.send_json("s", &()).await;
    assert_eq!(client.outputs::<()>(1, T).await.len(), 1);
    node.stop().await;

    let mut slow = None;
    let mut steps = None;
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let key = key.key();
        match (key.name(), value) {
            ("truso_slow_handle_total", DebugValue::Counter(n)) => slow = Some(n),
            ("truso_step_seconds", DebugValue::Histogram(samples)) => {
                let labels: Vec<(&str, &str)> =
                    key.labels().map(|l| (l.key(), l.value())).collect();
                assert_eq!(labels, [("agent_type", name.as_str())]);
                steps = Some(samples.iter().map(|s| s.into_inner()).collect::<Vec<_>>());
            }
            _ => {}
        }
    }
    assert_eq!(slow, Some(1));
    assert_eq!(steps, Some(vec![0.005]));
}
