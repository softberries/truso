//! Snapshots and the partition watermark (M3a) with real node processes:
//! owners killed with SIGKILL or aborted at the snapshot fail points, and an
//! owner stopped with SIGSTOP inside a unit of work that writes snapshots.
//! The nodes run the counter agent under the snapshot policy `every` 5,
//! `max_lag` 40 (one command appends 3 journal records, so an agent is
//! snapshotted at every second command, and one left behind becomes a
//! straggler of the forced pass). Every takeover is by a node with an empty
//! state directory, so it recovers from the snapshots and the journal from
//! the watermark; its `partition recovered` lines show it.
//!
//! In the end of each test the state equals a full replay of the commands:
//! every agent's outputs, in seq order, are the running sums of the amounts
//! sent to it ([`expected_outputs`]); every stored snapshot holds the value
//! its agent had at its `next_seq`, none is ahead of the journal, and every
//! journal record below the watermark is covered by its agent's snapshot;
//! and the journal checker finds the history clean ([`assert_end`]).
//!
//! Set `TRUSO_CHAOS_SEED` to replay a run's random choices; every test prints
//! the seed it used.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use counter::Cmd;
use rng::Rng;
use serde_json::Value;
use tokio::sync::Mutex;
use truso_core::Envelope;
use truso_storage::{PartitionSnapshots, Storage, partition_for};
use truso_testkit::{Backend, CommandClient, JournalChecker, NodeHandle, ProcessCluster};

mod common;
mod rng;

/// Partitions of both agent types.
const PARTITIONS: i32 = 4;
/// The snapshot policy of every node, `<every>:<max_lag>`.
const POLICY: &str = "5:40";
/// Journal records one counter command appends.
const RECORDS_PER_COMMAND: usize = 3;
/// The most snapshots one unit of work of the forced pass puts
/// (`SNAPSHOT_UNIT_MAX` in `truso-runtime`).
const SNAPSHOT_UNIT_MAX: usize = 256;
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// `SIGABRT`, what `std::process::abort` raises at a fail point.
const SIGABRT: i32 = 6;
/// Kafka only: transaction timeout of a node held inside a transaction,
/// well above `T`, so that the broker's own timeout cannot be what fences
/// it (as in zombie.rs).
const HELD_TXN_TIMEOUT_MS: &str = "600000";
/// Message of the line logged when a partition has been opened.
const RECOVERED: &str = "partition recovered";
/// Message of the runner's error line for a fenced writer.
const FENCED: &str = "writer fenced";
/// Message of the runner's debug line for a committed unit of work.
const COMMITTED: &str = "transaction committed";
/// How often a node's log is read while waiting for a line.
const POLL: Duration = Duration::from_millis(100);

/// Held by each test for its whole run: the tests time node work on a shared
/// backend, so they run one at a time even without `--test-threads=1`.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// One test's agent types, nodes and model of the commands sent.
struct Run {
    /// Storage for the test's clients and readers.
    storage: Arc<dyn Storage>,
    /// The counter agent type's name.
    counter: String,
    /// The echo-LLM agent type's name (the nodes run it too; it gets nothing).
    echo: String,
    /// The state store the nodes are given.
    store: String,
    cluster: ProcessCluster,
    client: CommandClient,
    /// The amounts sent to each agent, in order.
    model: BTreeMap<String, Vec<i64>>,
}

impl Run {
    /// Sets up both agent types' storage under names unique to this run;
    /// the nodes get `store`.
    async fn new(prefix: &str, store: String) -> Run {
        let (storage, [counter, echo]) =
            setup([prefix, &format!("{prefix}-echo")], PARTITIONS).await;
        let cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
        eprintln!("{prefix}: node logs in {}", cluster.log_dir().display());
        let client = CommandClient::new(Arc::clone(&storage), &counter);
        Run {
            storage,
            counter,
            echo,
            store,
            cluster,
            client,
            model: BTreeMap::new(),
        }
    }

    /// The state directory of logical node `label`.
    fn state_dir(&self, label: &str) -> String {
        let dir = self.cluster.state_dir(label);
        dir.to_str().expect("UTF-8 state dir").to_owned()
    }

    /// Starts a node with the state directory of logical node `label`, the
    /// snapshot policy [`POLICY`], the runner's debug lines and `extra`
    /// added to its environment.
    fn spawn(&mut self, label: &str, extra: &[(&str, &str)]) -> NodeHandle {
        let state_dir = self.state_dir(label);
        let partitions = PARTITIONS.to_string();
        let mut env = vec![
            // Passed explicitly: with a state directory and no store named,
            // a node would use the library default (redb).
            ("TRUSO_STORE", self.store.as_str()),
            ("TRUSO_STATE_DIR", state_dir.as_str()),
            ("TRUSO_PARTITIONS", partitions.as_str()),
            // A killed node holds its partitions until its liveness timeout
            // (Kafka: group session) expires; 6 s is the broker's default
            // minimum.
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
            ("TRUSO_COUNTER_NAME", self.counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", self.echo.as_str()),
            ("TRUSO_SNAPSHOTS", POLICY),
            // `transaction committed` lines.
            ("RUST_LOG", "info,truso_runtime=debug"),
        ];
        env.extend_from_slice(extra);
        self.cluster.spawn(&env)
    }

    /// Sends `Add { amount }` to `agent` and records it in the model.
    async fn add(&mut self, agent: &str, amount: i64) {
        self.client.send_json(agent, &Cmd::Add { amount }).await;
        self.model.entry(agent.to_owned()).or_default().push(amount);
    }

    /// How many commands were sent.
    fn sent(&self) -> usize {
        self.model.values().map(Vec::len).sum()
    }

    /// The committed snapshots and watermark of every partition.
    async fn load_all(&self) -> Vec<PartitionSnapshots> {
        let mut all = Vec::new();
        for p in 0..PARTITIONS {
            all.push(load(self.storage.as_ref(), &self.counter, p).await);
        }
        all
    }
}

/// The committed snapshots and watermark of partition `p` of `name`.
async fn load(storage: &dyn Storage, name: &str, p: i32) -> PartitionSnapshots {
    tokio::time::timeout(T, storage.snapshots().load(name, p))
        .await
        .expect("the snapshot load did not end")
        .unwrap()
}

/// The committed journal of partition `p` of `name`, with offsets.
async fn partition_journal(storage: &dyn Storage, name: &str, p: i32) -> Vec<(i64, Envelope)> {
    tokio::time::timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("the journal read did not reach the end")
        .unwrap()
}

/// The outputs an agent sent `amounts`, in order, has after a full replay:
/// the running sums.
fn expected_outputs(amounts: &[i64]) -> Vec<i64> {
    amounts
        .iter()
        .scan(0, |sum, amount| {
            *sum += amount;
            Some(*sum)
        })
        .collect()
}

/// The values of each agent's committed outputs, in seq order.
async fn outputs_by_agent(storage: &dyn Storage, name: &str) -> BTreeMap<String, Vec<i64>> {
    let mut by_agent: BTreeMap<String, Vec<(u64, i64)>> = BTreeMap::new();
    for out in all_outputs(storage, name, PARTITIONS).await {
        let value = serde_json::from_slice::<counter::Output>(&out.payload)
            .expect("a counter output")
            .value;
        by_agent
            .entry(out.agent_id.clone())
            .or_default()
            .push((out.seq, value));
    }
    by_agent
        .into_iter()
        .map(|(agent, mut outs)| {
            outs.sort_unstable();
            (agent, outs.into_iter().map(|(_, value)| value).collect())
        })
        .collect()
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
            "partition {p}: the snapshot of {agent} at seq {} is ahead of its journal at \
             {journal_next}",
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

/// Asserts that every stored snapshot of `name` is right: none is ahead of
/// the journal and every record below a watermark is covered
/// ([`assert_covered`]); each covers whole commands, and holds the value a
/// full replay of the commands it covers gives, by `model` (the amounts
/// sent to each agent, in order). Returns how many snapshots and
/// watermarks are stored.
async fn assert_snapshots(
    storage: &dyn Storage,
    name: &str,
    model: &BTreeMap<String, Vec<i64>>,
) -> (usize, usize) {
    let (mut snapshots, mut watermarks) = (0, 0);
    for p in 0..PARTITIONS {
        let records = partition_journal(storage, name, p).await;
        let snaps = load(storage, name, p).await;
        watermarks += usize::from(assert_covered(p, &records, &snaps).is_some());
        for (agent, record) in &snaps.snapshots {
            assert!(
                !record.erased && record.blob.is_none() && record.key_id.is_none(),
                "partition {p}: the snapshot of {agent} is not a plain cell"
            );
            let covered = records
                .iter()
                .filter(|(_, env)| env.agent_id == *agent && env.seq < record.next_seq)
                .count();
            assert_eq!(
                covered % RECORDS_PER_COMMAND,
                0,
                "partition {p}: the snapshot of {agent} at seq {} covers part of a command",
                record.next_seq
            );
            let commands = covered / RECORDS_PER_COMMAND;
            let amounts = model
                .get(agent)
                .unwrap_or_else(|| panic!("a snapshot of {agent}, which got no command"));
            let cell: Value = serde_json::from_slice(&record.payload).expect("a JSON cell");
            let expected: i64 = amounts[..commands].iter().sum();
            assert_eq!(
                cell["state"]["value"],
                Value::from(expected),
                "partition {p}: the snapshot of {agent} at seq {} ({commands} commands)",
                record.next_seq
            );
            snapshots += 1;
        }
    }
    (snapshots, watermarks)
}

/// Asserts the end state every test here shares, once every command of
/// `run` is answered: each agent's outputs are [`expected_outputs`] of the
/// amounts sent to it, none missing or duplicated; every stored snapshot
/// is right ([`assert_snapshots`]); and the journal checker finds the
/// history clean. Returns how many snapshots and watermarks are stored.
async fn assert_end(run: &Run) -> (usize, usize) {
    let storage = run.storage.as_ref();
    let outs = outputs_by_agent(storage, &run.counter).await;
    let expected: BTreeMap<String, Vec<i64>> = run
        .model
        .iter()
        .map(|(agent, amounts)| (agent.clone(), expected_outputs(amounts)))
        .collect();
    assert!(
        outs == expected,
        "the outputs differ from a full replay of the commands: {}",
        differences(&outs, &expected)
    );
    let stored = assert_snapshots(storage, &run.counter, &run.model).await;
    let check = JournalChecker::check(storage, &run.counter, PARTITIONS);
    tokio::time::timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap()
        .assert_clean();
    stored
}

/// The agents whose outputs differ, with both lists, for a failure message.
fn differences(outs: &BTreeMap<String, Vec<i64>>, expected: &BTreeMap<String, Vec<i64>>) -> String {
    let agents: BTreeSet<&String> = outs.keys().chain(expected.keys()).collect();
    agents
        .into_iter()
        .filter(|a| outs.get(*a) != expected.get(*a))
        .map(|a| {
            format!(
                "\n{a}: got {:?}, expected {:?}",
                outs.get(a),
                expected.get(a)
            )
        })
        .collect()
}

/// The `from_snapshots` count of each `partition recovered` line of agent
/// type `name` in `log`, by partition (the last line of each).
fn recovered_from_snapshots(log: &str, name: &str) -> BTreeMap<i32, usize> {
    log.lines()
        .filter(|l| l.contains(RECOVERED) && field(l, "agent_type") == Some(name))
        .map(|l| {
            let number = |key| {
                field(l, key)
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or_else(|| panic!("no {key} in {l:?}"))
            };
            (
                number("partition") as i32,
                number("from_snapshots") as usize,
            )
        })
        .collect()
}

/// The partition and output count of each `transaction committed` line of
/// agent type `name` in `log`, in order.
fn committed_lines(log: &str, name: &str) -> Vec<(i32, usize)> {
    log.lines()
        .filter(|l| l.contains(&format!(" {COMMITTED} ")) && field(l, "agent_type") == Some(name))
        .map(|l| {
            let number = |key| {
                field(l, key)
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or_else(|| panic!("no {key} in {l:?}"))
            };
            (number("partition") as i32, number("outputs"))
        })
        .collect()
}

/// Waits until `node` has recovered every partition of the counter agent,
/// and returns the snapshots each recovery started from, by partition.
///
/// # Panics
///
/// If `node` exits first, or does not within `T`.
async fn wait_recovered(run: &mut Run, node: &NodeHandle) -> BTreeMap<i32, usize> {
    let deadline = Instant::now() + T;
    loop {
        let recovered = recovered_from_snapshots(&run.cluster.log(node), &run.counter);
        if recovered.len() == PARTITIONS as usize {
            return recovered;
        }
        assert!(
            run.cluster.is_running(node),
            "node {} exited before it recovered every partition:\n{}",
            node.id(),
            run.cluster.log(node)
        );
        assert!(
            Instant::now() < deadline,
            "node {} did not recover every partition within {T:?}",
            node.id()
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Whether the nodes batch: they do by default, unless `TRUSO_BATCH`
/// (inherited by the nodes) is `1:0`.
fn batching() -> bool {
    std::env::var("TRUSO_BATCH").map_or(true, |b| b.trim() != "1:0")
}

/// The disk store of the test that restarts a node on its state directory:
/// `TRUSO_STORE` unless that is `memory`, else redb.
fn disk_store() -> String {
    let store = store("redb");
    if store == "memory" {
        "redb".to_owned()
    } else {
        store
    }
}

/// Sends commands to `agents` agents in turn, random amounts, while `node`
/// runs, until it exits: at least `min` (and, unbatched, exactly `min`),
/// at most 1 000. With batching, the commands are spread over many units.
async fn send_until_exit(
    run: &mut Run,
    rng: &mut Rng,
    node: &NodeHandle,
    agents: usize,
    min: usize,
) {
    const MAX_SENT: usize = 1_000;
    let mut sent = 0;
    while sent < min || (batching() && sent < MAX_SENT && run.cluster.is_running(node)) {
        let agent = format!("agent-{}", sent % agents);
        run.add(&agent, rng.range(1, 10) as i64).await;
        sent += 1;
        if batching() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// An owner aborted at `snapshot_before_commit` loses nothing: the unit it
/// held did not land (the outputs committed are those of its logged
/// commits, and no snapshot is ahead of the journal), and a node with an
/// empty state directory recovers from the snapshots committed before and
/// finishes the work. Run for the 2nd and the 7th snapshotting unit.
#[tokio::test(flavor = "multi_thread")]
async fn kill_before_the_commit_of_a_unit_with_snapshots_loses_nothing() {
    let _turn = ONE_AT_A_TIME.lock().await;
    /// Commands sent to the node that aborts, at least: enough for 7
    /// snapshotting units unbatched (one per second command of an agent).
    const SENT: usize = 40;
    const AGENTS: usize = 12;
    let started = Instant::now();
    let mut rng = Rng::new("kill_before_the_commit_of_a_unit_with_snapshots_loses_nothing");
    for n in [2, 7] {
        let mut run = Run::new(&format!("snap-before-{n}"), store("memory")).await;
        let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.counter).await;
        let spec = format!("snapshot_before_commit:{n}");
        let a = run.spawn("a", &[("TRUSO_FAILPOINT", &spec)]);
        let log_file = run.cluster.log_dir().join(format!("node-{}.log", a.id()));
        send_until_exit(&mut run, &mut rng, &a, AGENTS, SENT).await;
        let status = run.cluster.wait_exit(a, T);
        assert_eq!(
            status.signal(),
            Some(SIGABRT),
            "{spec}: node did not abort: {status:?}"
        );

        // The held unit did not land: what is committed is what A logged.
        let log = std::fs::read_to_string(&log_file).expect("read node log");
        let logged: usize = committed_lines(&log, &run.counter)
            .iter()
            .map(|(_, outputs)| outputs)
            .sum();
        assert_eq!(
            all_outputs(run.storage.as_ref(), &run.counter, PARTITIONS)
                .await
                .len(),
            logged,
            "{spec}: outputs committed before the abort"
        );
        let before = run.load_all().await;
        for (p, snaps) in before.iter().enumerate() {
            let p = p as i32;
            let records = partition_journal(run.storage.as_ref(), &run.counter, p).await;
            assert_covered(p, &records, snaps);
        }
        let stored: usize = before.iter().map(|s| s.snapshots.len()).sum();
        assert!(stored > 0, "{spec}: no snapshot committed before the abort");

        // B, with an empty state directory, recovers from the snapshots and
        // finishes; then one more command proves it live.
        let b = run.spawn("b", &[]);
        let from = wait_recovered(&mut run, &b).await;
        assert!(
            from.values().sum::<usize>() > 0,
            "{spec}: B recovered no partition from snapshots: {from:?}"
        );
        let sent = run.sent();
        outputs.wait_for(sent, &spec, &mut run.cluster, &[&b]).await;
        run.add("agent-0", 1).await;
        outputs
            .wait_for(sent + 1, &spec, &mut run.cluster, &[&b])
            .await;
        let (snapshots, watermarks) = assert_end(&run).await;
        eprintln!(
            "{spec}: {} commands, {stored} snapshots before the abort, B from snapshots \
             {from:?}, {snapshots} snapshots and {watermarks} watermarks in the end",
            sent + 1
        );
    }
    eprintln!(
        "kill_before_the_commit_of_a_unit_with_snapshots_loses_nothing: 2 aborts, {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// An owner aborted at `snapshot_after_commit`, after a unit with snapshots
/// committed and before its local store recorded it: restarted on its own
/// disk store, it resumes from that store (no partition from snapshots, no
/// store wiped) and finishes; killed again, a node with an empty state
/// directory recovers from the snapshots and the journal from the
/// watermark.
///
/// The state store is a disk store even when `TRUSO_STORE` is `memory`:
/// the test is about what a stale store holds.
#[tokio::test(flavor = "multi_thread")]
async fn kill_after_the_commit_before_the_local_store_write() {
    let _turn = ONE_AT_A_TIME.lock().await;
    const SENT: usize = 40;
    const AGENTS: usize = 12;
    /// The snapshotting unit after whose commit A aborts.
    const HIT: usize = 7;
    let started = Instant::now();
    let mut rng = Rng::new("kill_after_the_commit_before_the_local_store_write");
    let mut run = Run::new("snap-after", disk_store()).await;
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.counter).await;
    let spec = format!("snapshot_after_commit:{HIT}");

    // 1. A aborts right after the commit of its HIT-th unit with snapshots.
    let a = run.spawn("a", &[("TRUSO_FAILPOINT", &spec)]);
    let log_file = run.cluster.log_dir().join(format!("node-{}.log", a.id()));
    send_until_exit(&mut run, &mut rng, &a, AGENTS, SENT).await;
    let status = run.cluster.wait_exit(a, T);
    assert_eq!(
        status.signal(),
        Some(SIGABRT),
        "{spec}: node did not abort: {status:?}"
    );
    // The aborted unit committed (its commit line was never logged), with
    // the outputs of its commands.
    let log = std::fs::read_to_string(&log_file).expect("read node log");
    let logged: usize = committed_lines(&log, &run.counter)
        .iter()
        .map(|(_, outputs)| outputs)
        .sum();
    let committed = all_outputs(run.storage.as_ref(), &run.counter, PARTITIONS)
        .await
        .len();
    assert!(
        committed > logged,
        "{spec}: the unit A aborted after did not commit ({committed} outputs, {logged} logged)"
    );
    assert_snapshots(run.storage.as_ref(), &run.counter, &run.model).await;

    // 2. A restarts on its own store: it resumes from it, without reading
    //    snapshots, and finishes the work and one more round.
    let a = run.spawn("a", &[]);
    let from = wait_recovered(&mut run, &a).await;
    assert!(
        from.values().all(|n| *n == 0),
        "the restart on A's store recovered from snapshots: {from:?}"
    );
    let sent = run.sent();
    outputs
        .wait_for(sent, "A restarted on its store", &mut run.cluster, &[&a])
        .await;
    for i in 0..AGENTS {
        run.add(&format!("agent-{i}"), rng.range(1, 10) as i64)
            .await;
    }
    let sent = run.sent();
    outputs
        .wait_for(sent, "A's last round", &mut run.cluster, &[&a])
        .await;
    assert_store_used(&run.store, &run.state_dir("a"), &run.counter);
    assert_store_trusted(&run.store, &run.cluster);
    run.cluster.kill9(a);

    // 3. C, with an empty state directory, recovers from the snapshots.
    let c = run.spawn("c", &[]);
    let from_c = wait_recovered(&mut run, &c).await;
    assert!(
        from_c.values().sum::<usize>() > 0,
        "C recovered no partition from snapshots: {from_c:?}"
    );
    run.add("agent-0", 1).await;
    outputs
        .wait_for(sent + 1, "C, probe command", &mut run.cluster, &[&c])
        .await;
    let (snapshots, watermarks) = assert_end(&run).await;
    eprintln!(
        "kill_after_the_commit_before_the_local_store_write: {} store, {} commands, C from \
         snapshots {from_c:?}, {snapshots} snapshots and {watermarks} watermarks; {:.1} s",
        run.store,
        sent + 1,
        started.elapsed().as_secs_f64()
    );
}

/// Many stragglers in one partition: the forced pass commits more than
/// [`SNAPSHOT_UNIT_MAX`] of them in extra units first, and the owner is
/// killed right after the first extra unit committed, before the second.
/// Exactly the oldest [`SNAPSHOT_UNIT_MAX`] stragglers' snapshots are then
/// stored, with a watermark; a node with an empty state directory recovers
/// from them and finishes the pass and the work.
///
/// The nodes take up to 1 024 commands per unit, waiting up to 5 s, so
/// the [`STRAGGLERS`] commands sent before the first node starts are one
/// unit (checked): no agent gets to 5 records, and before the next unit
/// almost all are more than `max_lag` behind the journal head.
#[tokio::test(flavor = "multi_thread")]
async fn kill_during_the_forced_pass() {
    let _turn = ONE_AT_A_TIME.lock().await;
    /// Agents of partition 0 with one command each: more than two extra
    /// units of stragglers.
    const STRAGGLERS: usize = 700;
    /// Batching of both nodes, set whatever `TRUSO_BATCH` says.
    const BATCH: &str = "1024:5000";
    /// Agents that get a second command at the end.
    const SECOND: usize = 50;
    let started = Instant::now();
    let mut rng = Rng::new("kill_during_the_forced_pass");
    let mut run = Run::new("snap-forced", store("memory")).await;
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.counter).await;
    let agents: Vec<String> = (0..)
        .map(|i| format!("straggler-{i}"))
        .filter(|a| partition_for(a, PARTITIONS) == 0)
        .take(STRAGGLERS)
        .collect();

    // 1. One command per agent, sent before A starts; A commits them in
    //    one unit, which writes no snapshot.
    for a in &agents {
        run.add(a, rng.range(1, 10) as i64).await;
    }
    let spec = "snapshot_after_commit:1";
    let a = run.spawn("a", &[("TRUSO_FAILPOINT", spec), ("TRUSO_BATCH", BATCH)]);
    let log_file = run.cluster.log_dir().join(format!("node-{}.log", a.id()));
    outputs
        .wait_for(STRAGGLERS, "A's first unit", &mut run.cluster, &[&a])
        .await;
    let committed = committed_lines(&run.cluster.log(&a), &run.counter);
    assert_eq!(
        committed,
        vec![(0, STRAGGLERS)],
        "the stragglers' commands were not one unit"
    );

    // 2. One more command: the forced pass before its unit snapshots the
    //    stragglers; A aborts after its first extra unit committed.
    run.add(&agents[0], 1).await;
    let status = run.cluster.wait_exit(a, T);
    assert_eq!(
        status.signal(),
        Some(SIGABRT),
        "{spec}: node did not abort: {status:?}"
    );
    let log = std::fs::read_to_string(&log_file).expect("read node log");
    assert_eq!(
        committed_lines(&log, &run.counter),
        vec![(0, STRAGGLERS)],
        "A committed another unit before the extra unit it aborted after"
    );
    assert_eq!(
        all_outputs(run.storage.as_ref(), &run.counter, PARTITIONS)
            .await
            .len(),
        STRAGGLERS,
        "the command after the stragglers' was committed"
    );
    let snaps = load(run.storage.as_ref(), &run.counter, 0).await;
    let stored: BTreeSet<&str> = snaps.snapshots.iter().map(|(a, _)| a.as_str()).collect();
    let oldest: BTreeSet<&str> = agents[..SNAPSHOT_UNIT_MAX]
        .iter()
        .map(String::as_str)
        .collect();
    assert_eq!(
        stored, oldest,
        "the snapshots stored are not exactly the first extra unit's (the oldest stragglers)"
    );
    let records = partition_journal(run.storage.as_ref(), &run.counter, 0).await;
    let watermark = assert_covered(0, &records, &snaps);
    assert!(
        watermark.is_some(),
        "the first extra unit wrote no watermark"
    );

    // 3. B, with an empty state directory, recovers partition 0 from those
    //    snapshots, finishes the pass and the command, then takes a second
    //    command for some agents.
    let b = run.spawn("b", &[("TRUSO_BATCH", BATCH)]);
    let from = wait_recovered(&mut run, &b).await;
    assert_eq!(
        from.get(&0),
        Some(&SNAPSHOT_UNIT_MAX),
        "B's recovery of partition 0: {from:?}"
    );
    outputs
        .wait_for(STRAGGLERS + 1, "B", &mut run.cluster, &[&b])
        .await;
    for _ in 0..SECOND {
        let agent = agents[rng.range(0, STRAGGLERS as u64) as usize].clone();
        run.add(&agent, rng.range(1, 10) as i64).await;
    }
    outputs
        .wait_for(
            STRAGGLERS + 1 + SECOND,
            "B's second round",
            &mut run.cluster,
            &[&b],
        )
        .await;
    let (snapshots, watermarks) = assert_end(&run).await;
    // Every agent but those of the journal's last `max_lag` offsets had
    // become a straggler, and B snapshotted them all.
    let in_p0 = load(run.storage.as_ref(), &run.counter, 0)
        .await
        .snapshots
        .len();
    assert!(
        in_p0 > 2 * SNAPSHOT_UNIT_MAX,
        "only {in_p0} snapshots in partition 0 after B's forced pass"
    );
    eprintln!(
        "kill_during_the_forced_pass: watermark after the kill {watermark:?}, {in_p0} \
         snapshots in partition 0, {snapshots} snapshots and {watermarks} watermarks; {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// Nodes killed with SIGKILL six times while commands keep coming, each
/// replaced by a node with an empty state directory: the state stays equal
/// to a full replay of the commands.
#[tokio::test(flavor = "multi_thread")]
async fn repeated_kills_keep_state_equal_to_full_replay() {
    let _turn = ONE_AT_A_TIME.lock().await;
    const KILLS: usize = 6;
    const AGENTS: u64 = 50;
    /// A cap on the commands sent; the kills end the sending long before.
    const MAX_COMMANDS: usize = 20_000;
    /// Pause between two commands of the sender.
    const PACE: Duration = Duration::from_millis(10);
    let started = Instant::now();
    let mut rng = Rng::new("repeated_kills_keep_state_equal_to_full_replay");
    let mut run = Run::new("snap-kills", store("memory")).await;
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.counter).await;

    // Sends Adds to random agents until told to stop, recording them.
    let stop = Arc::new(AtomicBool::new(false));
    let sender = {
        let client = CommandClient::new(Arc::clone(&run.storage), &run.counter);
        let mut rng = Rng::from_seed(rng.next());
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut model: BTreeMap<String, Vec<i64>> = BTreeMap::new();
            for _ in 0..MAX_COMMANDS {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let agent = format!("agent-{}", rng.range(0, AGENTS));
                let amount = rng.range(1, 10) as i64;
                client.send_json(&agent, &Cmd::Add { amount }).await;
                model.entry(agent).or_default().push(amount);
                tokio::time::sleep(PACE).await;
            }
            model
        })
    };

    // Each node, on a state directory of its own, recovers, commits an
    // output, runs for a random 200..1500 ms and is killed.
    let mut kills_at = Vec::new();
    let mut from_snapshots = Vec::new();
    for k in 0..KILLS {
        let before = outputs.get();
        let node = run.spawn(&format!("node-{k}"), &[]);
        let from = wait_recovered(&mut run, &node).await;
        from_snapshots.push(from.values().sum::<usize>());
        outputs
            .wait_for(
                before + 1,
                "a node between kills",
                &mut run.cluster,
                &[&node],
            )
            .await;
        tokio::time::sleep(Duration::from_millis(rng.range(200, 1500))).await;
        run.cluster.kill9(node);
        kills_at.push(outputs.get());
    }
    assert!(
        !sender.is_finished(),
        "the commands stopped coming before the last kill"
    );
    stop.store(true, Ordering::SeqCst);
    run.model = sender.await.unwrap();

    // A last node finishes the work, then proves it is live.
    let node = run.spawn("last", &[]);
    let from = wait_recovered(&mut run, &node).await;
    assert!(
        from.values().sum::<usize>() > 0,
        "the last node recovered no partition from snapshots: {from:?}"
    );
    let sent = run.sent();
    outputs
        .wait_for(sent, "the last node", &mut run.cluster, &[&node])
        .await;
    run.add("agent-0", 1).await;
    outputs
        .wait_for(sent + 1, "the last node, probe", &mut run.cluster, &[&node])
        .await;
    let (snapshots, watermarks) = assert_end(&run).await;
    eprintln!(
        "repeated_kills_keep_state_equal_to_full_replay: TRUSO_CHAOS_SEED={}: {} commands, \
         {KILLS} kills at committed outputs {kills_at:?}, recovered from snapshots \
         {from_snapshots:?} then {from:?}, {snapshots} snapshots and {watermarks} watermarks; \
         {:.1} s",
        rng.seed,
        sent + 1,
        started.elapsed().as_secs_f64()
    );
}

/// Node A is held at `snapshot_before_commit` inside its 3rd unit with
/// snapshots, then stopped with SIGSTOP, longer than its liveness timeout.
/// Node B, with an empty state directory, takes over and answers every
/// command. When A resumes, its held commit is fenced, and the stored
/// snapshots and watermarks are what they were once B had settled: A
/// wrote no snapshot and moved no watermark. The cluster still works, A
/// included.
#[tokio::test(flavor = "multi_thread")]
async fn zombie_owner_cannot_write_a_snapshot_or_move_the_watermark() {
    let _turn = ONE_AT_A_TIME.lock().await;
    const AGENTS: usize = 12;
    /// Commands sent after A resumed.
    const SECOND: usize = 24;
    /// The most commands sent while waiting for the hold.
    const MAX_SENT: usize = 1_000;
    let started = Instant::now();
    let postgres = fixture().await.backend() == Backend::Postgres;
    let mut rng = Rng::new("zombie_owner_cannot_write_a_snapshot_or_move_the_watermark");
    let mut run = Run::new("snap-zombie", store("memory")).await;
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.counter).await;
    let release = run.cluster.log_dir().join("release");
    let release_str = release.to_str().expect("UTF-8 log dir").to_owned();
    let hold_line = "failpoint-hold snapshot_before_commit";

    // 1. A holds inside its 3rd unit with snapshots, and is stopped.
    let mut a_env = vec![
        ("TRUSO_FAILPOINT", "snapshot_before_commit:3:hold"),
        ("TRUSO_FAILPOINT_RELEASE", release_str.as_str()),
    ];
    if !postgres {
        a_env.push(("TRUSO_TRANSACTION_TIMEOUT_MS", HELD_TXN_TIMEOUT_MS));
    }
    let a = run.spawn("a", &a_env);
    let mut sent = 0;
    while !run.cluster.log(&a).contains(hold_line) {
        assert!(
            sent < MAX_SENT,
            "A did not hold within {MAX_SENT} commands:\n{}",
            run.cluster.log(&a)
        );
        assert!(
            run.cluster.is_running(&a),
            "A exited before holding:\n{}",
            run.cluster.log(&a)
        );
        run.add(&format!("agent-{}", sent % AGENTS), rng.range(1, 10) as i64)
            .await;
        sent += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    run.cluster.pause(&a);

    // 2. B takes over with an empty state directory and answers every
    //    command, the ones A held included; then the stored snapshots and
    //    watermarks are read.
    let b = run.spawn("b", &[]);
    let from = wait_recovered(&mut run, &b).await;
    assert!(
        from.values().sum::<usize>() > 0,
        "B recovered no partition from snapshots: {from:?}"
    );
    let sent = run.sent();
    outputs
        .wait_for(sent, "B answers every command", &mut run.cluster, &[&b])
        .await;
    let settled = run.load_all().await;

    // 3. A resumes: its held commit is fenced, and changes nothing stored.
    std::fs::write(&release, b"").expect("create the release file");
    run.cluster.resume(&a);
    let counter = run.counter.clone();
    let deadline = Instant::now() + T;
    loop {
        let log = run.cluster.log(&a);
        let fenced = log
            .lines()
            .any(|l| l.contains(FENCED) && field(l, "agent_type") == Some(counter.as_str()));
        if fenced {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "A was not fenced within {T:?}:\n{log}"
        );
        tokio::time::sleep(POLL).await;
    }
    let after = run.load_all().await;
    assert!(
        after == settled,
        "the resumed owner changed the stored snapshots or watermarks: before {:?}, after {:?}",
        summary(&settled),
        summary(&after)
    );

    // 4. The cluster still works, A included.
    for i in 0..SECOND {
        run.add(&format!("agent-{}", i % AGENTS), rng.range(1, 10) as i64)
            .await;
    }
    outputs
        .wait_for(
            sent + SECOND,
            "after the resume",
            &mut run.cluster,
            &[&a, &b],
        )
        .await;
    for node in [a, b] {
        run.cluster.terminate(&node);
        let status = run.cluster.wait_exit(node, T);
        assert!(status.success(), "a node did not stop cleanly: {status:?}");
    }
    let (snapshots, watermarks) = assert_end(&run).await;
    eprintln!(
        "zombie_owner_cannot_write_a_snapshot_or_move_the_watermark: {} commands, B from \
         snapshots {from:?}, {snapshots} snapshots and {watermarks} watermarks; {:.1} s",
        sent + SECOND,
        started.elapsed().as_secs_f64()
    );
}

/// Each partition's watermark and its snapshots as `(agent, next_seq)`,
/// for a failure message.
fn summary(all: &[PartitionSnapshots]) -> Vec<(Option<i64>, BTreeMap<&str, u64>)> {
    all.iter()
        .map(|s| {
            let seqs = s
                .snapshots
                .iter()
                .map(|(a, r)| (a.as_str(), r.next_seq))
                .collect();
            (s.watermark, seqs)
        })
        .collect()
}
