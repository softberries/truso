//! The runtime-kept conversation and its compaction (M3c) with real node
//! processes: nodes killed with SIGKILL while agents compact, and a cluster
//! that mixes this node with the previous release's (`main` before M3c,
//! built by [`prev_node`]).
//!
//! The first test drives the chaos node's `talker` agent (see
//! `chaos_node.rs`), which compacts past 4 turns: every `Say` must get
//! exactly one reply, and every compaction must send its delayed call once
//! and write its view right after the summary's result. Each kill lands
//! inside a compaction by construction: the test holds the nodes' summary
//! calls (the chaos node's `TRUSO_SUMMARY_GATE`) and kills a node that sent
//! one while they were held; the nodes' logs must then show at least one
//! summary call per kill found pending and sent again. The next two show
//! that the previous node fails closed on what this one writes: it exits on
//! the first conversation record (kind 18) or on a snapshot of format 2,
//! writes nothing and logs no turn, and this node then resumes. The last
//! shows the upgrade path: this node opens the previous node's format 1
//! snapshots instead of replaying the whole journal.
//!
//! `TRUSO_CHAOS_AGENTS` (default 200) and `TRUSO_CHAOS_KILLS` (default 4)
//! size the first test; `TRUSO_TAKEOVER_BOUND_MS` replaces the takeover
//! bound; `TRUSO_CHAOS_SEED` replays a run's random choices (the test prints
//! the seed it used). `TRUSO_PREV_NODE` names a prebuilt previous node.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{
    Follower, OutputCount, Step, T, all_outputs, assert_store_trusted, assert_store_used, field,
    fixture, setup, store,
};
use rng::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use takeover::takeover_bound;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use truso_core::{
    Agent, AgentCell, Compaction, Ctx, Decision, Envelope, Input, Kind, ViewUpdate, apply_journal,
};
use truso_storage::{PartitionSnapshots, Storage, partition_for};
use truso_testkit::{CommandClient, JournalChecker, NodeHandle, ProcessCluster};

mod common;
#[path = "common/prev_node.rs"]
mod prev_node;
mod rng;
mod takeover;

/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Liveness timeout of the nodes: a killed node's partitions are free after
/// it (6 s is the broker's default minimum).
const LIVENESS: Duration = Duration::from_secs(6);
/// Time a node may take, beyond that, to start and to open its partitions.
const STARTUP: Duration = Duration::from_secs(10);
/// The model of the talker's summary calls (`chaos_node.rs`).
const SUMMARY_MODEL: &str = "sum";
/// How often a node's log, the outputs or the snapshots are looked at.
const POLL: Duration = Duration::from_millis(100);
/// Message of the line logged when a partition has been opened.
const RECOVERED: &str = "partition recovered";
/// Message of the runner's debug line for an effect it sends.
const DISPATCHING: &str = "dispatching effect";
/// Message of the runtime's warning when it ignored the snapshots.
const IGNORED: &str = "snapshots ignored";
/// A snapshot policy that never snapshots in these tests: no agent gets a
/// million records, and no watermark moves by a quarter of the lag.
const NO_SNAPSHOTS: &str = "1000000:1000000000000";
/// Held by each test for its whole run: the tests time node work on a shared
/// backend, so they run one at a time even without `--test-threads=1`.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// What the talker emits for each reply.
#[derive(Deserialize, Debug)]
struct Said {
    said: String,
    reply: String,
}

/// The text of the `i`-th `Say` to `agent`: unique, and found in no other
/// text a node writes unless that text holds a turn.
fn say_text(agent: &str, i: usize) -> String {
    format!("utterance-{i}-of-{agent}-qz7")
}

/// The reply the fake LLM gives to a conversation whose last user turn is
/// `text`.
fn echoed(text: &str) -> String {
    format!("echo: {text}")
}

/// `name` from the environment as a number, else `default`.
fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|e| panic!("{name}={v:?} is not a number: {e}"))
    })
}

/// The talker's view of its journal, for folding: its state and events as
/// the chaos node's `talker` has them (none).
struct Talker;

/// The talker's state: none.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct Quiet {}

/// The talker records no event.
#[derive(Serialize, Deserialize)]
enum Never {}

impl Agent for Talker {
    const TYPE: &'static str = "talker";
    type State = Quiet;
    type Command = Value;
    type Event = Never;

    fn handle(_state: &Quiet, _input: Input<Value>, _ctx: &mut Ctx) -> Decision<Never> {
        Decision::Reject("only folded here".to_owned())
    }

    fn apply(_state: &mut Quiet, event: &Never) {
        match *event {}
    }
}

/// The committed journal of partition `p` of `name`, with offsets.
async fn partition_journal(storage: &dyn Storage, name: &str, p: i32) -> Vec<(i64, Envelope)> {
    tokio::time::timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("the journal read did not reach the end")
        .unwrap()
}

/// Every agent's journal records of `name`, in seq order.
async fn journals(
    storage: &dyn Storage,
    name: &str,
    partitions: i32,
) -> BTreeMap<String, Vec<Envelope>> {
    let mut by_agent: BTreeMap<String, Vec<Envelope>> = BTreeMap::new();
    for p in 0..partitions {
        for (_, env) in partition_journal(storage, name, p).await {
            by_agent.entry(env.agent_id.clone()).or_default().push(env);
        }
    }
    for records in by_agent.values_mut() {
        records.sort_by_key(|env| env.seq);
    }
    by_agent
}

/// The committed snapshots and watermark of partition `p` of `name`.
async fn snapshots(storage: &dyn Storage, name: &str, p: i32) -> PartitionSnapshots {
    tokio::time::timeout(T, storage.snapshots().load(name, p))
        .await
        .expect("the snapshot load did not end")
        .unwrap()
}

/// Asserts that the journal checker finds the history of `name` clean.
async fn assert_clean(storage: &dyn Storage, name: &str, partitions: i32) {
    let check = JournalChecker::check(storage, name, partitions);
    tokio::time::timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap()
        .assert_clean();
}

/// Asserts that every `Say` in `said` (agent to its texts) has exactly one
/// committed reply, the fake LLM's echo of it, and that no other reply was
/// committed.
async fn assert_one_reply_each(
    storage: &dyn Storage,
    name: &str,
    partitions: i32,
    said: &BTreeMap<String, Vec<String>>,
) {
    let mut replies: BTreeMap<String, usize> = BTreeMap::new();
    let outs = all_outputs(storage, name, partitions).await;
    for out in &outs {
        let reply: Said = serde_json::from_slice(&out.payload).expect("a talker output");
        assert_eq!(
            reply.reply,
            echoed(&reply.said),
            "{}: the reply does not answer the last user turn",
            out.agent_id
        );
        *replies.entry(reply.said).or_default() += 1;
    }
    let expected: usize = said.values().map(Vec::len).sum();
    let wrong: Vec<(&String, usize)> = said
        .values()
        .flatten()
        .map(|t| (t, replies.get(t).copied().unwrap_or(0)))
        .filter(|(_, n)| *n != 1)
        .take(10)
        .collect();
    assert!(
        wrong.is_empty(),
        "Says without exactly one reply (text, replies): {wrong:?}"
    );
    assert_eq!(outs.len(), expected, "replies to no Say were committed");
}

// ---- Kills during compaction -----------------------------------------------

/// Partitions of the agent types of the kill test.
const KILL_PARTITIONS: i32 = 8;
/// Nodes running at any time in the kill test.
const NODES: usize = 2;
/// `Say`s sent to each talker, each after its previous reply.
const SAYS: usize = 6;
/// Talkers, unless `TRUSO_CHAOS_AGENTS` says otherwise.
const AGENTS: usize = 200;
/// Kills, unless `TRUSO_CHAOS_KILLS` says otherwise.
const KILLS: usize = 4;
/// Kills happen within this share of the `Say`s sent.
const KILL_SHARE: f64 = 0.9;
/// Kill points are placed within this share of the `Say`s sent: lower
/// than [`KILL_SHARE`], because a kill waits for a held summary call after
/// its point ([`victim_in_compaction`]) while other `Say`s go on being sent.
const KILL_POINT_SHARE: f64 = 0.8;

/// Sends each talker of `agents` its [`SAYS`] `Say`s, each once the reply to
/// its previous one is committed, until all are sent; counts them in
/// `total`.
async fn drive(
    storage: Arc<dyn Storage>,
    name: String,
    agents: Vec<String>,
    total: Arc<AtomicUsize>,
) {
    let client = Arc::new(CommandClient::new(Arc::clone(&storage), &name));
    let mut replies = Follower::follow(storage.as_ref(), &name, BTreeMap::new(), |r, o| {
        *r.entry(o.agent_id).or_insert(0usize) += 1;
        true
    })
    .await;
    let mut sent: BTreeMap<String, usize> = agents.into_iter().map(|a| (a, 0)).collect();
    let ready = |sent: &BTreeMap<String, usize>, r: &BTreeMap<String, usize>| -> Vec<String> {
        sent.iter()
            .filter(|(a, n)| **n < SAYS && r.get(*a).copied().unwrap_or(0) >= **n)
            .map(|(a, _)| a.clone())
            .collect()
    };
    while sent.values().any(|n| *n < SAYS) {
        let step = replies
            .wait_step(POLL, |r| !ready(&sent, r).is_empty())
            .await;
        if let Step::ReaderStopped(error) = step {
            panic!("the driver's output reader stopped: {error}");
        }
        let now = ready(&sent, &replies.get());
        let mut sends = JoinSet::new();
        for agent in now {
            let n = sent.get_mut(&agent).expect("a talker");
            let text = say_text(&agent, *n);
            *n += 1;
            let client = Arc::clone(&client);
            sends.spawn(async move {
                client
                    .send_json(&agent, &json!({"Say": {"text": text}}))
                    .await;
            });
        }
        let n = sends.len();
        while let Some(r) = sends.join_next().await {
            r.expect("send task");
        }
        total.fetch_add(n, Ordering::Relaxed);
    }
}

/// The call id and model of every LLM call of agent type `name` that a
/// node of `log` found pending when it opened a partition and sent again
/// (its `dispatching effect` lines of origin `Recovered`).
fn recovered_calls(log: &str, name: &str) -> Vec<(String, String)> {
    let between = |line: &str, start: &str, end: &str| -> String {
        let from = line
            .find(start)
            .unwrap_or_else(|| panic!("no {start} in {line:?}"))
            + start.len();
        let to = line[from..]
            .find(end)
            .unwrap_or_else(|| panic!("no {end} in {line:?}"));
        line[from..from + to].to_owned()
    };
    log.lines()
        .filter(|l| {
            l.contains(DISPATCHING)
                && l.contains("origin=Recovered")
                && field(l, "agent_type") == Some(name)
        })
        .map(|l| {
            (
                between(l, "call_id: CallId(\"", "\""),
                between(l, "model: \"", "\""),
            )
        })
        .collect()
}

/// Asserts what every compaction of `agent`, whose journal is `records` in
/// seq order, must leave: its delayed call sent once and answered at most
/// once, each view right after its summary call's result, from the same
/// input, and the view versions 1, 2, 3, ... Returns the number of
/// compactions started and views written.
fn assert_compactions(agent: &str, records: &[Envelope]) -> (usize, usize) {
    let calls = |kinds: &[Kind], call_id: &str| {
        records
            .iter()
            .filter(|e| kinds.contains(&e.kind()) && e.call_id.as_deref() == Some(call_id))
            .count()
    };
    let started: Vec<&Envelope> = records
        .iter()
        .filter(|e| e.kind() == Kind::CompactionStarted)
        .collect();
    for start in &started {
        let deferred = start.call_id.as_deref().expect("the delayed call's id");
        let compaction: Compaction =
            serde_json::from_slice(&start.payload).expect("a compaction payload");
        assert_eq!(
            compaction.deferred.as_ref().unwrap().call_id.as_str(),
            deferred,
            "{agent}"
        );
        assert_eq!(
            calls(&[Kind::LlmIntent], deferred),
            1,
            "{agent}: the call delayed at seq {} is not sent exactly once",
            start.seq
        );
        assert!(
            calls(&[Kind::LlmResult, Kind::LlmFailed], deferred) <= 1,
            "{agent}: the call delayed at seq {} has more than one outcome",
            start.seq
        );
        assert_eq!(
            calls(&[Kind::LlmIntent], compaction.summary_call.as_str()),
            1,
            "{agent}: the summary call of seq {} is not sent exactly once",
            start.seq
        );
    }
    let mut versions = Vec::new();
    for view in records
        .iter()
        .filter(|e| e.kind() == Kind::ContextViewUpdated)
    {
        let update: ViewUpdate = serde_json::from_slice(&view.payload).expect("a view payload");
        let before = records
            .iter()
            .find(|e| e.seq + 1 == view.seq)
            .expect("a record before the view");
        assert!(
            before.kind() == Kind::LlmResult
                && before.call_id.as_deref() == Some(update.call_id.as_str())
                && before.cause == view.cause,
            "{agent}: the view at seq {} does not directly follow its summary's result \
             (before it: {:?} of call {:?})",
            view.seq,
            before.kind(),
            before.call_id
        );
        versions.push(update.version);
    }
    let expected: Vec<u64> = (1..=versions.len() as u64).collect();
    assert_eq!(versions, expected, "{agent}: view versions");
    (started.len(), versions.len())
}

/// While the summary gate is closed: waits until a node of `live` sends a
/// summary call of agent type `name` and returns its index (a random one
/// of those that did, if several did in the same look). That call is held
/// until the gate opens, and its `CompactionStarted` was committed before
/// it was sent, so killing that node now kills it inside a compaction.
/// Only lines that start after the gate was closed count.
///
/// # Panics
///
/// If a node exits, or none sends a summary call within `T`.
async fn victim_in_compaction(
    cluster: &mut ProcessCluster,
    live: &[(NodeHandle, String)],
    name: &str,
    rng: &mut Rng,
    kill: usize,
) -> usize {
    let dir = cluster.log_dir().to_owned();
    let path = |n: &NodeHandle| dir.join(format!("node-{}.log", n.id()));
    let len = |p: &Path| std::fs::metadata(p).map_or(0, |m| m.len() as usize);
    let from: Vec<usize> = live.iter().map(|(n, _)| len(&path(n))).collect();
    let deadline = Instant::now() + T;
    loop {
        let mut sending = Vec::new();
        for (i, (node, _)) in live.iter().enumerate() {
            if let Some(status) = cluster.exit_status(node) {
                panic!("node {} exited ({status}) before kill {kill}", node.id());
            }
            let bytes = std::fs::read(path(node)).expect("read node log");
            let new = String::from_utf8_lossy(&bytes[from[i].min(bytes.len())..]).into_owned();
            // The first line may have started before the gate closed.
            let lines = new.split_once('\n').map_or("", |(_, rest)| rest);
            let sent_one = lines.lines().any(|l| {
                l.contains(DISPATCHING)
                    && l.contains("origin=Committed")
                    && l.contains(&format!("model: \"{SUMMARY_MODEL}\""))
                    && field(l, "agent_type") == Some(name)
            });
            if sent_one {
                sending.push(i);
            }
        }
        if !sending.is_empty() {
            return sending[rng.range(0, sending.len() as u64) as usize];
        }
        assert!(
            Instant::now() < deadline,
            "kill {kill}: no node sent a summary call within {T:?} of the gate closing"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn talkers_survive_kills_during_compaction() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let agents = env_usize("TRUSO_CHAOS_AGENTS", AGENTS);
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    let total = agents * SAYS;
    let store = store("redb");
    let mut rng = Rng::new("talkers_survive_kills_during_compaction");
    let (storage, [name, counter, echo]) = setup(
        ["conv-kills", "conv-kills-counter", "conv-kills-echo"],
        KILL_PARTITIONS,
    )
    .await;
    let talkers: Vec<String> = (0..agents).map(|a| format!("talker-{a}")).collect();
    let slot = total as f64 * KILL_POINT_SHARE / kills as f64;
    let kill_points: Vec<usize> = (0..kills)
        .map(|i| ((i as f64 + rng.range(0, 1000) as f64 / 1000.0) * slot) as usize)
        .collect();
    eprintln!(
        "{agents} talkers, {total} Says, {kills} kills at Says sent {kill_points:?}, store \
         {store}; TRUSO_CHAOS_SEED={}",
        rng.seed
    );

    let mut cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
    eprintln!("node logs in {}", cluster.log_dir().display());
    let partitions = KILL_PARTITIONS.to_string();
    let liveness = LIVENESS.as_millis().to_string();
    let gate = cluster.log_dir().join("summary-gate");
    let gate_env = gate.to_str().expect("UTF-8 log dir").to_owned();
    let spawn = |cluster: &mut ProcessCluster, label: &str| -> (NodeHandle, String) {
        let dir = cluster.state_dir(label);
        let dir = dir.to_str().expect("UTF-8 state dir").to_owned();
        let node = cluster.spawn(&[
            ("TRUSO_PARTITIONS", partitions.as_str()),
            ("TRUSO_TALKER_AGENT_NAME", name.as_str()),
            ("TRUSO_COUNTER_NAME", counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
            ("TRUSO_LIVENESS_TIMEOUT_MS", liveness.as_str()),
            ("TRUSO_STORE", store.as_str()),
            ("TRUSO_STATE_DIR", dir.as_str()),
            ("TRUSO_SUMMARY_GATE", gate_env.as_str()),
            // `dispatching effect` lines.
            ("RUST_LOG", "info,truso_runtime::runner=debug"),
        ]);
        (node, label.to_owned())
    };
    let mut live: Vec<(NodeHandle, String)> = (0..NODES)
        .map(|i| spawn(&mut cluster, &format!("n{i}")))
        .collect();
    let mut labels: BTreeSet<String> = live.iter().map(|(_, l)| l.clone()).collect();

    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;
    let sent = Arc::new(AtomicUsize::new(0));
    let driver = tokio::spawn(drive(
        Arc::clone(&storage),
        name.clone(),
        talkers.clone(),
        Arc::clone(&sent),
    ));

    // Each kill: wait for its point, then hold the summary calls and kill
    // a node that sends one while they are held ([`victim_in_compaction`]),
    // so that the kill lands inside a compaction; then let the summaries
    // go and start the replacement, on the killed node's state directory
    // after an odd numbered kill and on a fresh one after an even numbered
    // kill.
    for (i, point) in kill_points.iter().enumerate() {
        let kill = i + 1;
        let deadline = Instant::now() + T;
        while sent.load(Ordering::Relaxed) < *point {
            for (node, _) in &live {
                if let Some(status) = cluster.exit_status(node) {
                    panic!(
                        "node {} exited ({status}) before kill {kill}; seed {}:\n{}",
                        node.id(),
                        rng.seed,
                        cluster.log(node)
                    );
                }
            }
            assert!(
                Instant::now() < deadline,
                "kill {kill}: {point} Says not sent within {T:?} (sent {}); seed {}",
                sent.load(Ordering::Relaxed),
                rng.seed
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        std::fs::write(&gate, b"").expect("close the summary gate");
        let index = victim_in_compaction(&mut cluster, &live, &name, &mut rng, kill).await;
        let (victim, label) = live.swap_remove(index);
        let node = victim.id();
        cluster.kill9(victim);
        std::fs::remove_file(&gate).expect("open the summary gate");
        let at = sent.load(Ordering::Relaxed);
        assert!(
            (at as f64) < total as f64 * KILL_SHARE,
            "kill {kill} came after {at} of {total} Says were sent, past the first {}%; \
             seed {}",
            KILL_SHARE * 100.0,
            rng.seed
        );
        let label = if kill % 2 == 1 {
            label
        } else {
            format!("r{kill}")
        };
        labels.insert(label.clone());
        live.push(spawn(&mut cluster, &label));
        eprintln!(
            "kill {kill}: node {node} at {at} of {total} Says sent, at {:.1} s",
            started.elapsed().as_secs_f64()
        );
    }
    let handles: Vec<&NodeHandle> = live.iter().map(|(n, _)| n).collect();
    outputs
        .wait_for(total, "every reply", &mut cluster, &handles)
        .await;
    tokio::time::timeout(T, driver)
        .await
        .expect("the driver did not end")
        .expect("the driver failed");
    for (node, _) in &live {
        assert!(
            cluster.is_running(node),
            "node {} exited; seed {}",
            node.id(),
            rng.seed
        );
    }

    // Every Say has exactly one reply, and the history is clean.
    let said: BTreeMap<String, Vec<String>> = talkers
        .iter()
        .map(|a| (a.clone(), (0..SAYS).map(|i| say_text(a, i)).collect()))
        .collect();
    assert_one_reply_each(storage.as_ref(), &name, KILL_PARTITIONS, &said).await;
    assert_clean(storage.as_ref(), &name, KILL_PARTITIONS).await;

    // Every compaction left what it must, and each journal folds to a
    // conversation with nothing outstanding.
    let by_agent = journals(storage.as_ref(), &name, KILL_PARTITIONS).await;
    assert_eq!(by_agent.len(), agents, "talkers with a journal");
    let (mut compactions, mut views) = (0, 0);
    for (agent, records) in &by_agent {
        let (c, v) = assert_compactions(agent, records);
        assert!(c > 0 && v > 0, "{agent} never compacted");
        compactions += c;
        views += v;
        let mut cell = AgentCell::<Talker>::default();
        for env in records {
            apply_journal(&mut cell, env)
                .unwrap_or_else(|e| panic!("{agent}: seq {} does not fold: {e}", env.seq));
        }
        assert!(
            cell.pending_calls.is_empty()
                && cell.conversation.call.is_none()
                && cell.conversation.compacting.is_none(),
            "{agent}: a call is still outstanding after every reply"
        );
        assert_eq!(
            cell.conversation.view.as_ref().map(|v| v.version),
            Some(v as u64),
            "{agent}: the folded view is not the last one written"
        );
    }

    // The kills hit compactions in flight: nodes that opened a partition
    // found summary calls pending and sent them again.
    let deferred: BTreeSet<&str> = by_agent
        .values()
        .flatten()
        .filter(|e| e.kind() == Kind::CompactionStarted)
        .filter_map(|e| e.call_id.as_deref())
        .collect();
    let (mut summaries, mut delayed, mut other) = (0, 0, 0);
    for entry in std::fs::read_dir(cluster.log_dir()).expect("read node log directory") {
        let path = entry.expect("node log entry").path();
        let is_log = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("node-") && n.ends_with(".log"));
        if !is_log {
            continue;
        }
        let log = std::fs::read_to_string(&path).expect("read node log");
        for (call_id, model) in recovered_calls(&log, &name) {
            if model == SUMMARY_MODEL {
                summaries += 1;
            } else if deferred.contains(call_id.as_str()) {
                delayed += 1;
            } else {
                other += 1;
            }
        }
    }
    eprintln!(
        "calls found pending and sent again: {summaries} summary calls, {delayed} delayed \
         calls, {other} other conversation calls"
    );
    assert!(
        summaries > 0 && summaries >= kills,
        "{summaries} summary calls found pending after {kills} kills: a kill did not land \
         inside a compaction; seed {}",
        rng.seed
    );
    for label in &labels {
        let dir = cluster.state_dir(label);
        assert_store_used(&store, dir.to_str().expect("UTF-8 state dir"), &name);
    }
    assert_store_trusted(&store, &cluster);
    eprintln!(
        "talkers_survive_kills_during_compaction: TRUSO_CHAOS_SEED={}: {total} replies, \
         {compactions} compactions, {views} views, {summaries} summary calls and {delayed} \
         delayed calls sent again, {:.1} s",
        rng.seed,
        started.elapsed().as_secs_f64()
    );
}

// ---- A node without M3c ----------------------------------------------------

/// One mixed-version test's agent types and nodes: this release's chaos
/// node and the previous release's, each in a cluster of its own.
struct Mixed {
    storage: Arc<dyn Storage>,
    partitions: i32,
    /// The talker agent type's name; the previous node runs its echo-LLM
    /// agent under it.
    talker: String,
    counter: String,
    echo: String,
    store: String,
    /// Nodes of this release.
    new: ProcessCluster,
    /// Nodes of the previous release.
    prev: ProcessCluster,
    client: CommandClient,
    /// The `Say`s sent to each talker, in order.
    said: BTreeMap<String, Vec<String>>,
}

impl Mixed {
    /// Sets up the agent types under names unique to this run; builds the
    /// previous node if needed.
    async fn new(prefix: &str, partitions: i32) -> Mixed {
        let (storage, [talker, counter, echo]) = setup(
            [
                prefix,
                &format!("{prefix}-counter"),
                &format!("{prefix}-echo"),
            ],
            partitions,
        )
        .await;
        let new = ProcessCluster::new(Path::new(NODE), fixture().await);
        let prev = ProcessCluster::new(&prev_node::path(), fixture().await);
        eprintln!(
            "{prefix}: node logs in {} (this release) and {} (previous)",
            new.log_dir().display(),
            prev.log_dir().display()
        );
        let client = CommandClient::new(Arc::clone(&storage), &talker);
        Mixed {
            storage,
            partitions,
            talker,
            counter,
            echo,
            store: store("redb"),
            new,
            prev,
            client,
            said: BTreeMap::new(),
        }
    }

    /// The environment of every node: state directory `dir`, snapshot
    /// policy `snapshots`, the echo-LLM agent under `echo`.
    fn env<'a>(
        &'a self,
        dir: &'a str,
        snapshots: &'a str,
        echo: &'a str,
    ) -> Vec<(&'a str, &'a str)> {
        vec![
            ("TRUSO_STORE", self.store.as_str()),
            ("TRUSO_STATE_DIR", dir),
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
            ("TRUSO_COUNTER_NAME", self.counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", echo),
            ("TRUSO_SNAPSHOTS", snapshots),
            ("RUST_LOG", "info,truso_runtime=debug"),
        ]
    }

    /// Starts a node of this release, running the talker, on the state
    /// directory of logical node `label`.
    fn spawn_new(&mut self, label: &str, snapshots: &str) -> NodeHandle {
        let dir = self.new.state_dir(label);
        let dir = dir.to_str().expect("UTF-8 state dir").to_owned();
        let partitions = self.partitions.to_string();
        let mut env = self.env(&dir, snapshots, &self.echo);
        env.push(("TRUSO_PARTITIONS", &partitions));
        env.push(("TRUSO_TALKER_AGENT_NAME", &self.talker));
        let env: Vec<(String, String)> = env
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.new.spawn(&env)
    }

    /// Starts a node of the previous release on the state directory of
    /// logical node `label`, running its echo-LLM agent under `echo`.
    fn spawn_prev(&mut self, label: &str, snapshots: &str, echo: &str) -> NodeHandle {
        let dir = self.prev.state_dir(label);
        let dir = dir.to_str().expect("UTF-8 state dir").to_owned();
        let partitions = self.partitions.to_string();
        let mut env = self.env(&dir, snapshots, echo);
        env.push(("TRUSO_PARTITIONS", &partitions));
        let env: Vec<(String, String)> = env
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.prev.spawn(&env)
    }

    /// Sends one `Say` to each of `agents`, the next of each, and waits
    /// until `outputs` has every reply, `node` doing the work.
    async fn say_round(&mut self, agents: &[String], outputs: &mut OutputCount, node: &NodeHandle) {
        for agent in agents {
            let said = self.said.entry(agent.clone()).or_default();
            let text = say_text(agent, said.len());
            said.push(text.clone());
            self.client
                .send_json(agent, &json!({"Say": {"text": text}}))
                .await;
        }
        let n = self.said.values().map(Vec::len).sum();
        outputs
            .wait_for(n, "the round's replies", &mut self.new, &[node])
            .await;
    }

    /// The talker's committed journal, partition by partition.
    async fn journal(&self) -> Vec<Vec<(i64, Envelope)>> {
        let mut all = Vec::new();
        for p in 0..self.partitions {
            all.push(partition_journal(self.storage.as_ref(), &self.talker, p).await);
        }
        all
    }
}

/// Talkers of the refusal tests.
const REFUSAL_AGENTS: usize = 5;
/// Rounds of one `Say` per talker before the previous node starts.
const REFUSAL_ROUNDS: usize = 4;

/// The refusal tests: this node's talkers get [`REFUSAL_ROUNDS`] `Say`s each
/// under snapshot policy `policy`; `ready` checks the snapshots it left
/// on the talker's one partition. The previous node, running its echo-LLM
/// agent under the talker's name, takes the partition from the killed node
/// and must exit with a failure, its log holding `refusal` and no turn,
/// the journal unchanged. This node then resumes.
async fn previous_node_refuses(
    prefix: &str,
    policy: &str,
    ready: impl Fn(&PartitionSnapshots) -> bool,
    refusal: &str,
) {
    let mut run = Mixed::new(prefix, 1).await;
    let agents: Vec<String> = (0..REFUSAL_AGENTS).map(|a| format!("talker-{a}")).collect();
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.talker).await;

    let a = run.spawn_new("a", policy);
    for _ in 0..REFUSAL_ROUNDS {
        run.say_round(&agents, &mut outputs, &a).await;
    }
    let deadline = Instant::now() + T;
    loop {
        let snaps = snapshots(run.storage.as_ref(), &run.talker, 0).await;
        if ready(&snaps) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the snapshots did not reach the state the test needs within {T:?}: {:?}",
            summary(&snaps)
        );
        tokio::time::sleep(POLL).await;
    }
    let journal = run.journal().await;
    let records: Vec<&Envelope> = journal.iter().flatten().map(|(_, env)| env).collect();
    assert!(
        records
            .iter()
            .any(|env| env.kind() == Kind::ConversationChanged),
        "the talkers wrote no conversation record"
    );

    // The previous node takes the partition from the killed node, and
    // refuses it.
    let talker = run.talker.clone();
    let prev = run.spawn_prev("prev", policy, &talker);
    let log_file = run.prev.log_dir().join(format!("node-{}.log", prev.id()));
    run.new.kill9(a);
    let bound = LIVENESS + takeover_bound() + STARTUP;
    let killed = Instant::now();
    let status = run.prev.wait_exit(prev, bound);
    let log = std::fs::read_to_string(log_file).expect("read the previous node's log");
    assert!(
        !status.success(),
        "the previous node exited with success after {:?}:\n{log}",
        killed.elapsed()
    );
    assert!(
        log.contains(refusal),
        "the previous node's log does not hold {refusal:?}:\n{log}"
    );
    for text in run.said.values().flatten() {
        let held = records
            .iter()
            .any(|env| String::from_utf8_lossy(&env.payload).contains(text.as_str()));
        assert!(
            held,
            "the journal holds no record of {text:?}: the check proves nothing"
        );
        assert!(
            !log.contains(text.as_str()),
            "the previous node's log holds the turn {text:?}"
        );
    }
    assert_eq!(
        run.journal().await,
        journal,
        "the journal changed while the previous node refused it"
    );
    eprintln!(
        "{prefix}: the previous node refused the partition {:.1} s after the kill ({status})",
        killed.elapsed().as_secs_f64()
    );

    // This node resumes.
    let a = run.spawn_new("a", policy);
    run.say_round(&agents, &mut outputs, &a).await;
    assert_one_reply_each(run.storage.as_ref(), &run.talker, run.partitions, &run.said).await;
    assert_clean(run.storage.as_ref(), &run.talker, run.partitions).await;
    assert!(run.new.is_running(&a), "this node exited after it resumed");
}

/// Each snapshot's agent, `next_seq` and format, and the watermark, for a
/// failure message.
fn summary(snaps: &PartitionSnapshots) -> (Vec<(String, u64, u32)>, Option<i64>) {
    let all = snaps
        .snapshots
        .iter()
        .map(|(agent, r)| (agent.clone(), r.next_seq, r.format))
        .collect();
    (all, snaps.watermark)
}

#[tokio::test(flavor = "multi_thread")]
async fn previous_node_refuses_conversation_records() {
    let _one = ONE_AT_A_TIME.lock().await;
    // No snapshot and no watermark: the previous node replays the journal
    // and meets the first conversation record.
    previous_node_refuses(
        "conv-prev-records",
        NO_SNAPSHOTS,
        |snaps| snaps.snapshots.is_empty() && snaps.watermark.is_none(),
        "unsupported journal record: unknown kind 18",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn previous_node_refuses_format_2_snapshots() {
    let _one = ONE_AT_A_TIME.lock().await;
    // A snapshot of every talker, all of format 2, and a watermark: the
    // previous node checks the snapshots' versions before it reads the
    // journal.
    previous_node_refuses(
        "conv-prev-format",
        "1:10",
        |snaps| {
            snaps.snapshots.len() == REFUSAL_AGENTS
                && snaps.snapshots.iter().all(|(_, r)| r.format == 2)
                && snaps.watermark.is_some()
        },
        "has schema version 1 and format 2, newer than this node's schema version 1 and \
         format 1",
    )
    .await;
}

/// Counter agents of the upgrade test, as many on each partition.
const UPGRADE_AGENTS: usize = 20;
/// Commands the previous node accepts in the upgrade test.
const UPGRADE_COMMANDS: usize = 200;
/// Partitions of the upgrade test.
const UPGRADE_PARTITIONS: i32 = 4;
/// The snapshot policy of the upgrade test: an agent is snapshotted every
/// few commands.
const UPGRADE_POLICY: &str = "5:40";

#[tokio::test(flavor = "multi_thread")]
async fn upgrade_recovers_from_format_1_snapshots_without_a_full_replay() {
    let _one = ONE_AT_A_TIME.lock().await;
    let mut run = Mixed::new("conv-upgrade", UPGRADE_PARTITIONS).await;
    let counter = run.counter.clone();
    let echo = run.echo.clone();
    let client = CommandClient::new(Arc::clone(&run.storage), &counter);
    // The same number of agents on every partition, so that each has
    // snapshots.
    let per_partition = UPGRADE_AGENTS / UPGRADE_PARTITIONS as usize;
    let mut of: BTreeMap<i32, Vec<String>> = BTreeMap::new();
    for i in 0.. {
        let agent = format!("counter-{i}");
        let on = of
            .entry(partition_for(&agent, UPGRADE_PARTITIONS))
            .or_default();
        if on.len() < per_partition {
            on.push(agent);
        }
        if of.values().map(Vec::len).sum::<usize>() == UPGRADE_AGENTS {
            break;
        }
    }
    let agents: Vec<String> = of.into_values().flatten().collect();
    let mut model: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &counter).await;

    // The previous node accepts the commands and leaves format 1 snapshots.
    let old = run.spawn_prev("old", UPGRADE_POLICY, &echo);
    for k in 0..UPGRADE_COMMANDS {
        let agent = &agents[k % agents.len()];
        let amount = 1 + k as i64;
        client.send_json(agent, &counter::Cmd::Add { amount }).await;
        model.entry(agent.clone()).or_default().push(amount);
    }
    outputs
        .wait_for(
            UPGRADE_COMMANDS,
            "the previous node's commands",
            &mut run.prev,
            &[&old],
        )
        .await;
    run.prev.terminate(&old);
    let status = run.prev.wait_exit(old, T);
    assert!(
        status.success(),
        "the previous node did not stop cleanly: {status}"
    );
    let mut journal_len = BTreeMap::new();
    for p in 0..run.partitions {
        let snaps = snapshots(run.storage.as_ref(), &counter, p).await;
        assert!(
            !snaps.snapshots.is_empty() && snaps.snapshots.iter().all(|(_, r)| r.format == 1),
            "partition {p}: not all snapshots the previous node left are of format 1: {:?}",
            summary(&snaps)
        );
        journal_len.insert(
            p,
            partition_journal(run.storage.as_ref(), &counter, p)
                .await
                .len(),
        );
    }

    // This node, on a fresh state directory, opens them.
    let new = run.spawn_new("new", UPGRADE_POLICY);
    let deadline = Instant::now() + T;
    let recovered: Vec<String> = loop {
        let log = run.new.log(&new);
        let lines: Vec<String> = log
            .lines()
            .filter(|l| l.contains(RECOVERED) && field(l, "agent_type") == Some(counter.as_str()))
            .map(str::to_owned)
            .collect();
        if lines.len() == run.partitions as usize {
            assert!(
                !log.contains(IGNORED),
                "this node ignored the previous node's snapshots:\n{log}"
            );
            break lines;
        }
        assert!(
            run.new.is_running(&new),
            "this node exited before it opened every partition:\n{log}"
        );
        assert!(
            Instant::now() < deadline,
            "this node did not open every partition within {T:?}:\n{log}"
        );
        tokio::time::sleep(POLL).await;
    };
    for line in &recovered {
        let number = |key| -> usize {
            field(line, key)
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| panic!("no {key} in {line:?}"))
        };
        let p = number("partition") as i32;
        assert!(
            number("from_snapshots") > 0,
            "partition {p} was not opened from snapshots: {line}"
        );
        assert!(
            number("replayed") < journal_len[&p],
            "partition {p} replayed its whole journal of {} records: {line}",
            journal_len[&p]
        );
        assert_eq!(field(line, "wiped"), Some("false"), "{line}");
    }

    // Its counters are the sums: one more command each shows them.
    for (k, agent) in agents.iter().enumerate() {
        let amount = 1000 + k as i64;
        client.send_json(agent, &counter::Cmd::Add { amount }).await;
        model.entry(agent.clone()).or_default().push(amount);
    }
    outputs
        .wait_for(
            UPGRADE_COMMANDS + UPGRADE_AGENTS,
            "this node's commands",
            &mut run.new,
            &[&new],
        )
        .await;
    let mut by_agent: BTreeMap<String, Vec<(u64, i64)>> = BTreeMap::new();
    for out in all_outputs(run.storage.as_ref(), &counter, run.partitions).await {
        let value = serde_json::from_slice::<counter::Output>(&out.payload)
            .expect("a counter output")
            .value;
        by_agent
            .entry(out.agent_id)
            .or_default()
            .push((out.seq, value));
    }
    for (agent, amounts) in &model {
        let mut outs = by_agent.remove(agent).expect("outputs of the agent");
        outs.sort_unstable();
        let values: Vec<i64> = outs.into_iter().map(|(_, v)| v).collect();
        let sums: Vec<i64> = amounts
            .iter()
            .scan(0, |sum, a| {
                *sum += a;
                Some(*sum)
            })
            .collect();
        assert_eq!(values, sums, "{agent}: the values are not the running sums");
    }
    assert!(
        by_agent.is_empty(),
        "outputs of unknown agents: {by_agent:?}"
    );
    assert_clean(run.storage.as_ref(), &counter, run.partitions).await;
    assert_store_used(
        &run.store,
        run.new.state_dir("new").to_str().expect("UTF-8 state dir"),
        &counter,
    );
}
