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
//! summary call per kill found pending and sent again. The second sends
//! `regenerate` to a share of the talkers and kills, the same way, a node
//! inside a regeneration effect: each regeneration must be answered once
//! and write at most one view, and another node must run again a
//! regeneration the killed node held. The next two show
//! that the previous node fails closed on what this one writes: it exits on
//! the first conversation record (kind 18) or on a snapshot of this node's
//! format ([`SNAPSHOT_FORMAT`]),
//! writes nothing and logs no turn, and this node then resumes. The last
//! shows the upgrade path: this node opens the previous node's format 1
//! snapshots instead of replaying the whole journal.
//!
//! `TRUSO_CHAOS_AGENTS` (default 200) and `TRUSO_CHAOS_KILLS` (default 4)
//! size the first two tests; `TRUSO_TAKEOVER_BOUND_MS` replaces the takeover
//! bound; `TRUSO_CHAOS_SEED` replays a run's random choices (the test prints
//! the seed it used). `TRUSO_PREV_NODE` names a prebuilt previous node.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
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
use truso_storage::{PartitionSnapshots, SNAPSHOT_FORMAT, Storage, partition_for};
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

/// Sends each talker of `agents` its `Say`s numbered `from` to `to`
/// (exclusive), each once the reply to its previous one is committed, until
/// all are sent; counts them in `total`. Each talker has had its first
/// `from` `Say`s answered, or `from` is 0.
async fn drive(
    storage: Arc<dyn Storage>,
    name: String,
    agents: Vec<String>,
    (from, to): (usize, usize),
    total: Arc<AtomicUsize>,
) {
    let client = Arc::new(CommandClient::new(Arc::clone(&storage), &name));
    let mut replies = Follower::follow(storage.as_ref(), &name, BTreeMap::new(), |r, o| {
        *r.entry(o.agent_id).or_insert(0usize) += 1;
        true
    })
    .await;
    let mut sent: BTreeMap<String, usize> = agents.into_iter().map(|a| (a, from)).collect();
    let ready = |sent: &BTreeMap<String, usize>, r: &BTreeMap<String, usize>| -> Vec<String> {
        sent.iter()
            .filter(|(a, n)| **n < to && r.get(*a).copied().unwrap_or(0) >= **n)
            .map(|(a, _)| a.clone())
            .collect()
    };
    while sent.values().any(|n| *n < to) {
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

/// What [`assert_compactions`] counted in one agent's journal.
#[derive(Debug, Default, Clone, Copy)]
struct Compacted {
    /// Compactions started (`CompactionStarted` with a delayed call).
    compactions: usize,
    /// Regenerations started (`CompactionStarted` without one).
    regenerations: usize,
    /// Regenerations answered by a result and followed by their view.
    regenerated: usize,
    /// Views written, by compactions and regenerations.
    views: usize,
}

/// Asserts what every compaction of `agent`, whose journal is `records` in
/// seq order, must leave: its delayed call sent once and answered at most
/// once, each view right after its summary call's result, from the same
/// input, and the view versions 1, 2, 3, ... with `covers_up_to` never
/// decreasing. A regeneration (a `CompactionStarted` without a delayed
/// call) must have exactly one answer (`LlmResult` or `LlmFailed` of its
/// call id) after it, and at most one view of its call id. Returns what it
/// counted.
fn assert_compactions(agent: &str, records: &[Envelope]) -> Compacted {
    let calls = |kinds: &[Kind], call_id: &str| {
        records
            .iter()
            .filter(|e| kinds.contains(&e.kind()) && e.call_id.as_deref() == Some(call_id))
            .count()
    };
    let mut views: Vec<(&Envelope, ViewUpdate)> = Vec::new();
    for view in records
        .iter()
        .filter(|e| e.kind() == Kind::ContextViewUpdated)
    {
        let update: ViewUpdate = serde_json::from_slice(&view.payload).expect("a view payload");
        views.push((view, update));
    }
    let mut counted = Compacted::default();
    for start in records
        .iter()
        .filter(|e| e.kind() == Kind::CompactionStarted)
    {
        let id = start.call_id.as_deref().expect("the compaction's call id");
        let compaction: Compaction =
            serde_json::from_slice(&start.payload).expect("a compaction payload");
        let Some(deferred) = compaction.deferred.as_ref() else {
            // A regeneration: `id` is its own call.
            counted.regenerations += 1;
            assert_eq!(compaction.summary_call.as_str(), id, "{agent}");
            let answers: Vec<&Envelope> = records
                .iter()
                .filter(|e| {
                    e.seq > start.seq
                        && matches!(e.kind(), Kind::LlmResult | Kind::LlmFailed)
                        && e.call_id.as_deref() == Some(id)
                })
                .collect();
            assert_eq!(
                answers.len(),
                1,
                "{agent}: the regeneration started at seq {} does not have exactly one answer",
                start.seq
            );
            let regen_views = views
                .iter()
                .filter(|(_, u)| u.call_id.as_str() == id)
                .count();
            assert!(
                regen_views <= 1,
                "{agent}: the regeneration started at seq {} wrote {regen_views} views",
                start.seq
            );
            if answers[0].kind() == Kind::LlmResult && regen_views == 1 {
                counted.regenerated += 1;
            }
            continue;
        };
        counted.compactions += 1;
        let deferred = deferred.call_id.as_str();
        assert_eq!(deferred, id, "{agent}");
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
    let mut covered = 0;
    for (view, update) in &views {
        let seq = view.seq;
        let before = records
            .iter()
            .find(|e| e.seq + 1 == seq)
            .expect("a record before the view");
        assert!(
            before.kind() == Kind::LlmResult
                && before.call_id.as_deref() == Some(update.call_id.as_str())
                && before.cause == view.cause,
            "{agent}: the view at seq {seq} does not directly follow its summary's result \
             (before it: {:?} of call {:?})",
            before.kind(),
            before.call_id
        );
        assert!(
            update.covers_up_to >= covered,
            "{agent}: the view at seq {seq} covers up to {}, less than the one before it ({covered})",
            update.covers_up_to
        );
        covered = update.covers_up_to;
    }
    let versions: Vec<u64> = views.iter().map(|(_, u)| u.version).collect();
    let expected: Vec<u64> = (1..=versions.len() as u64).collect();
    assert_eq!(versions, expected, "{agent}: view versions");
    counted.views = versions.len();
    counted
}

/// Starts a kill test's node in `cluster` on the state directory of logical
/// node `label`, running the talker, counter and echo-LLM agent types named
/// `names`, with state store `store` and the summary gate at `gate`;
/// returns it with its label.
fn spawn_talker_node(
    cluster: &mut ProcessCluster,
    label: &str,
    names: [&str; 3],
    store: &str,
    gate: &Path,
) -> (NodeHandle, String) {
    let [name, counter, echo] = names;
    let partitions = KILL_PARTITIONS.to_string();
    let liveness = LIVENESS.as_millis().to_string();
    let dir = cluster.state_dir(label);
    let dir = dir.to_str().expect("UTF-8 state dir");
    let node = cluster.spawn(&[
        ("TRUSO_PARTITIONS", partitions.as_str()),
        ("TRUSO_TALKER_AGENT_NAME", name),
        ("TRUSO_COUNTER_NAME", counter),
        ("TRUSO_ECHO_LLM_NAME", echo),
        ("TRUSO_LIVENESS_TIMEOUT_MS", liveness.as_str()),
        ("TRUSO_STORE", store),
        ("TRUSO_STATE_DIR", dir),
        ("TRUSO_SUMMARY_GATE", gate.to_str().expect("UTF-8 log dir")),
        // `dispatching effect` lines.
        ("RUST_LOG", "info,truso_runtime::runner=debug"),
    ]);
    (node, label.to_owned())
}

/// The log file of `node` of a cluster whose logs are in `dir`.
fn log_path(dir: &Path, node: &NodeHandle) -> PathBuf {
    dir.join(format!("node-{}.log", node.id()))
}

/// The size of the file at `path`, 0 if there is none.
fn log_len(path: &Path) -> usize {
    std::fs::metadata(path).map_or(0, |m| m.len() as usize)
}

/// The whole lines of the log at `path` that start after byte `from`: the
/// line `from` falls in may have started before, so it is left out.
fn lines_after(path: &Path, from: usize) -> String {
    let bytes = std::fs::read(path).expect("read node log");
    let new = String::from_utf8_lossy(&bytes[from.min(bytes.len())..]).into_owned();
    new.split_once('\n')
        .map_or_else(String::new, |(_, rest)| rest.to_owned())
}

/// The length of the log of each node of `live`, in order.
fn live_log_lens(cluster: &ProcessCluster, live: &[(NodeHandle, String)]) -> Vec<usize> {
    let dir = cluster.log_dir();
    live.iter()
        .map(|(n, _)| log_len(&log_path(dir, n)))
        .collect()
}

/// Waits until a node of `live` logs a line that `sent` matches (`what`,
/// for the failure message) and returns its index (a random one of those
/// that did, if several did in the same look), with the length its log had
/// in `from` ([`live_log_lens`]). Only lines that start after `from` count.
///
/// # Panics
///
/// If a node exits, or none logs such a line within `T`.
async fn victim(
    cluster: &mut ProcessCluster,
    live: &[(NodeHandle, String)],
    from: &[usize],
    rng: &mut Rng,
    kill: usize,
    what: &str,
    sent: impl Fn(&str) -> bool,
) -> (usize, usize) {
    let dir = cluster.log_dir().to_owned();
    let deadline = Instant::now() + T;
    loop {
        let mut sending = Vec::new();
        for (i, (node, _)) in live.iter().enumerate() {
            if let Some(status) = cluster.exit_status(node) {
                panic!("node {} exited ({status}) before kill {kill}", node.id());
            }
            if lines_after(&log_path(&dir, node), from[i])
                .lines()
                .any(&sent)
            {
                sending.push(i);
            }
        }
        if !sending.is_empty() {
            let i = sending[rng.range(0, sending.len() as u64) as usize];
            return (i, from[i]);
        }
        assert!(
            Instant::now() < deadline,
            "kill {kill}: no node sent {what} within {T:?} of the gate closing"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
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
    let sent = |l: &str| {
        l.contains(DISPATCHING)
            && l.contains("origin=Committed")
            && l.contains(&format!("model: \"{SUMMARY_MODEL}\""))
            && field(l, "agent_type") == Some(name)
    };
    let from = live_log_lens(cluster, live);
    victim(cluster, live, &from, rng, kill, "a summary call", sent)
        .await
        .0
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
    let gate = cluster.log_dir().join("summary-gate");
    let spawn = |cluster: &mut ProcessCluster, label: &str| {
        spawn_talker_node(cluster, label, [&name, &counter, &echo], &store, &gate)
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
        (0, SAYS),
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
        let Compacted {
            compactions: c,
            regenerations,
            views: v,
            ..
        } = assert_compactions(agent, records);
        assert_eq!(
            regenerations, 0,
            "{agent}: a compaction without its delayed call"
        );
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

// ---- Kills during regeneration ---------------------------------------------

/// `Say`s each talker of the regeneration test has answered before the
/// regenerations: the third compacts (past 4 turns), so each has a view.
const REGEN_SAYS_BEFORE: usize = 3;
/// `Say`s each talker of the regeneration test is sent in all: one more
/// after the regenerations.
const REGEN_SAYS: usize = 4;
/// Share of the talkers that get a regenerate.
const REGEN_SHARE: f64 = 0.5;
/// How often the journals are read while regenerations are awaited.
const JOURNAL_POLL: Duration = Duration::from_secs(1);

/// The call ids of the regenerations of agent type `name` whose dispatch
/// `log` shows with origin `origin` (`Committed` or `Recovered`): its
/// `dispatching effect` lines of a `Regenerate` effect.
fn regeneration_dispatches(log: &str, name: &str, origin: &str) -> Vec<String> {
    const CALL: &str = "Regenerate { call_id: CallId(\"";
    log.lines()
        .filter(|l| {
            l.contains(DISPATCHING)
                && l.contains(&format!("origin={origin}"))
                && field(l, "agent_type") == Some(name)
        })
        .filter_map(|l| {
            let from = l.find(CALL)? + CALL.len();
            let to = l[from..].find('"')?;
            Some(l[from..from + to].to_owned())
        })
        .collect()
}

/// The length of every node log in `dir`, by node id.
fn log_lens(dir: &Path) -> BTreeMap<u64, usize> {
    let mut lens = BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("read node log directory") {
        let path = entry.expect("node log entry").path();
        let id = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("node-")?.strip_suffix(".log")?.parse().ok());
        if let Some(id) = id {
            lens.insert(id, log_len(&path));
        }
    }
    lens
}

/// Whether the regenerate sent to an agent whose journal is `records` has
/// settled: a regeneration started and every one started is answered, or
/// the journal holds a rejected input (which the test's checks then report).
fn regeneration_settled(records: &[Envelope]) -> bool {
    let started: Vec<&str> = records
        .iter()
        .filter(|e| e.kind() == Kind::CompactionStarted)
        .filter(|e| {
            serde_json::from_slice::<Compaction>(&e.payload)
                .expect("a compaction payload")
                .deferred
                .is_none()
        })
        .filter_map(|e| e.call_id.as_deref())
        .collect();
    let rejected = records.iter().any(|e| e.kind() == Kind::InputRejected);
    (rejected || !started.is_empty())
        && started.iter().all(|id| {
            records.iter().any(|e| {
                matches!(e.kind(), Kind::LlmResult | Kind::LlmFailed)
                    && e.call_id.as_deref() == Some(id)
            })
        })
}

/// Waits until the regenerate sent to each of `agents` has settled
/// ([`regeneration_settled`]), reading the journals of `name`.
///
/// # Panics
///
/// If a node of `live` exits, or the regenerations do not settle within
/// `T`.
async fn wait_regenerated(
    storage: &dyn Storage,
    name: &str,
    agents: &[String],
    cluster: &mut ProcessCluster,
    live: &[(NodeHandle, String)],
    what: &str,
) {
    let deadline = Instant::now() + T;
    loop {
        let by_agent = journals(storage, name, KILL_PARTITIONS).await;
        let waiting = agents
            .iter()
            .filter(|a| !by_agent.get(*a).is_some_and(|r| regeneration_settled(r)))
            .count();
        if waiting == 0 {
            return;
        }
        for (node, _) in live {
            if let Some(status) = cluster.exit_status(node) {
                panic!(
                    "{what}: node {} exited ({status}) while {waiting} regenerations were awaited",
                    node.id()
                );
            }
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {waiting} of {} regenerations not answered within {T:?}",
            agents.len()
        );
        tokio::time::sleep(JOURNAL_POLL).await;
    }
}

/// Waits until every node of `live` has opened a partition of agent type
/// `name`, so that no node joins the group, and moves partitions, while a
/// round holds its regenerations.
///
/// # Panics
///
/// If a node exits, or one opens no partition within `T`.
async fn wait_serving(cluster: &mut ProcessCluster, live: &[(NodeHandle, String)], name: &str) {
    let deadline = Instant::now() + T;
    loop {
        let mut idle = Vec::new();
        for (node, _) in live {
            if let Some(status) = cluster.exit_status(node) {
                panic!("node {} exited ({status}) before a round", node.id());
            }
            let serving = cluster
                .log(node)
                .lines()
                .any(|l| l.contains(RECOVERED) && field(l, "agent_type") == Some(name));
            if !serving {
                idle.push(node.id());
            }
        }
        if idle.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "nodes {idle:?} opened no partition of {name} within {T:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// One kill of the regeneration test.
struct RegenKill {
    /// The node killed.
    node: u64,
    /// The regenerations it had sent, held at the gate, when it was killed.
    held: BTreeSet<String>,
    /// The length of every node's log when it was killed: lines past it
    /// were written after the kill.
    logs_at_kill: BTreeMap<u64, usize>,
}

#[tokio::test(flavor = "multi_thread")]
async fn regenerations_survive_kills() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let agents = env_usize("TRUSO_CHAOS_AGENTS", AGENTS);
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    let store = store("redb");
    let mut rng = Rng::new("regenerations_survive_kills");
    let (storage, [name, counter, echo]) = setup(
        ["conv-regen", "conv-regen-counter", "conv-regen-echo"],
        KILL_PARTITIONS,
    )
    .await;
    let talkers: Vec<String> = (0..agents).map(|a| format!("talker-{a}")).collect();
    // A random share of the talkers get a regenerate, in one round per
    // kill (one round without kills).
    let mut chosen = talkers.clone();
    for i in (1..chosen.len()).rev() {
        let j = rng.range(0, i as u64 + 1) as usize;
        chosen.swap(i, j);
    }
    chosen.truncate((agents as f64 * REGEN_SHARE).ceil() as usize);
    let rounds: Vec<Vec<String>> = chosen
        .chunks(chosen.len().div_ceil(kills.max(1)).max(1))
        .map(<[String]>::to_vec)
        .collect();
    eprintln!(
        "{agents} talkers, {} regenerations in {} rounds, {kills} kills, store {store}; \
         TRUSO_CHAOS_SEED={}",
        chosen.len(),
        rounds.len(),
        rng.seed
    );

    let mut cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
    let dir = cluster.log_dir().to_owned();
    eprintln!("node logs in {}", dir.display());
    let gate = dir.join("summary-gate");
    let spawn = |cluster: &mut ProcessCluster, label: &str| {
        spawn_talker_node(cluster, label, [&name, &counter, &echo], &store, &gate)
    };
    let mut live: Vec<(NodeHandle, String)> = (0..NODES)
        .map(|i| spawn(&mut cluster, &format!("n{i}")))
        .collect();
    let mut labels: BTreeSet<String> = live.iter().map(|(_, l)| l.clone()).collect();

    // Every talker gets a view: its first Says are answered, the last of
    // them after a compaction.
    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;
    let sent = Arc::new(AtomicUsize::new(0));
    let driver = tokio::spawn(drive(
        Arc::clone(&storage),
        name.clone(),
        talkers.clone(),
        (0, REGEN_SAYS_BEFORE),
        Arc::clone(&sent),
    ));
    {
        let handles: Vec<&NodeHandle> = live.iter().map(|(n, _)| n).collect();
        outputs
            .wait_for(
                agents * REGEN_SAYS_BEFORE,
                "the replies before the regenerations",
                &mut cluster,
                &handles,
            )
            .await;
    }
    tokio::time::timeout(T, driver)
        .await
        .expect("the driver did not end")
        .expect("the driver failed");

    // Each round: hold the summary calls, send the round's regenerates and
    // kill a node that dispatches one of them while they are held, so that
    // the kill lands inside a regeneration effect; then let the summaries
    // go, start the replacement (on the killed node's state directory after
    // an odd numbered kill, a fresh one after an even numbered kill) and
    // wait until the round's regenerations are answered.
    let client = Arc::new(CommandClient::new(Arc::clone(&storage), &name));
    let mut killed: Vec<RegenKill> = Vec::new();
    for (i, round) in rounds.iter().enumerate() {
        let kill = i + 1;
        let killing = kill <= kills;
        // Taken before the sends: a dispatch of the round's regenerations
        // is logged after it.
        let mut from = Vec::new();
        if killing {
            wait_serving(&mut cluster, &live, &name).await;
            std::fs::write(&gate, b"").expect("close the summary gate");
            from = live_log_lens(&cluster, &live);
        }
        let mut sends = JoinSet::new();
        for agent in round {
            let client = Arc::clone(&client);
            let agent = agent.clone();
            sends.spawn(async move {
                client
                    .regenerate(&agent, None)
                    .await
                    .unwrap_or_else(|e| panic!("send the regenerate to {agent}: {e}"));
            });
        }
        while let Some(r) = sends.join_next().await {
            r.expect("send task");
        }
        if killing {
            let dispatched = |l: &str| {
                l.contains(DISPATCHING)
                    && l.contains("origin=Committed")
                    && l.contains("Regenerate {")
                    && field(l, "agent_type") == Some(name.as_str())
            };
            let (index, from) = victim(
                &mut cluster,
                &live,
                &from,
                &mut rng,
                kill,
                "a regeneration",
                dispatched,
            )
            .await;
            let (victim, label) = live.swap_remove(index);
            let node = victim.id();
            let logs_at_kill = log_lens(&dir);
            cluster.kill9(victim);
            let held: BTreeSet<String> = regeneration_dispatches(
                &lines_after(&dir.join(format!("node-{node}.log")), from),
                &name,
                "Committed",
            )
            .into_iter()
            .collect();
            assert!(
                !held.is_empty(),
                "kill {kill}: node {node} was chosen for a regeneration it did not send"
            );
            std::fs::remove_file(&gate).expect("open the summary gate");
            let label = if kill % 2 == 1 {
                label
            } else {
                format!("r{kill}")
            };
            labels.insert(label.clone());
            live.push(spawn(&mut cluster, &label));
            eprintln!(
                "kill {kill}: node {node}, {} regenerations held, at {:.1} s",
                held.len(),
                started.elapsed().as_secs_f64()
            );
            killed.push(RegenKill {
                node,
                held,
                logs_at_kill,
            });
        }
        let what = format!("round {kill}");
        wait_regenerated(storage.as_ref(), &name, round, &mut cluster, &live, &what).await;
    }

    assert_eq!(
        killed.len(),
        kills,
        "{} kills made of the {kills} asked for: {} regenerations in {} rounds are too few \
         for one kill each; raise TRUSO_CHAOS_AGENTS; seed {}",
        killed.len(),
        chosen.len(),
        rounds.len(),
        rng.seed
    );

    // The conversation goes on after the regenerations.
    let driver = tokio::spawn(drive(
        Arc::clone(&storage),
        name.clone(),
        talkers.clone(),
        (REGEN_SAYS_BEFORE, REGEN_SAYS),
        Arc::clone(&sent),
    ));
    let handles: Vec<&NodeHandle> = live.iter().map(|(n, _)| n).collect();
    outputs
        .wait_for(agents * REGEN_SAYS, "every reply", &mut cluster, &handles)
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
        .map(|a| (a.clone(), (0..REGEN_SAYS).map(|i| say_text(a, i)).collect()))
        .collect();
    assert_one_reply_each(storage.as_ref(), &name, KILL_PARTITIONS, &said).await;
    assert_clean(storage.as_ref(), &name, KILL_PARTITIONS).await;

    // Each regenerate was accepted and answered once, wrote its view, and
    // the compactions left what they must; each journal folds to a
    // conversation with nothing outstanding.
    let chosen: BTreeSet<&String> = chosen.iter().collect();
    let by_agent = journals(storage.as_ref(), &name, KILL_PARTITIONS).await;
    assert_eq!(by_agent.len(), agents, "talkers with a journal");
    let mut all = Compacted::default();
    for (agent, records) in &by_agent {
        let counted = assert_compactions(agent, records);
        let expected = usize::from(chosen.contains(agent));
        assert_eq!(
            counted.regenerations,
            expected,
            "{agent}: regenerations started (rejected inputs: {})",
            records
                .iter()
                .filter(|e| e.kind() == Kind::InputRejected)
                .count()
        );
        assert_eq!(
            counted.regenerated, expected,
            "{agent}: regenerations answered by a result and a view"
        );
        assert!(counted.compactions > 0, "{agent} never compacted");
        all.compactions += counted.compactions;
        all.regenerations += counted.regenerations;
        all.regenerated += counted.regenerated;
        all.views += counted.views;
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
            Some(counted.views as u64),
            "{agent}: the folded view is not the last one written"
        );
    }

    // The kills hit regenerations in flight: for each kill, a node other
    // than the killed one dispatched again, after the kill, a regeneration
    // the killed node held.
    let mut logs: BTreeMap<u64, String> = BTreeMap::new();
    for id in log_lens(&dir).into_keys() {
        logs.insert(
            id,
            std::fs::read_to_string(dir.join(format!("node-{id}.log"))).expect("read node log"),
        );
    }
    let mut redispatched = Vec::new();
    for k in &killed {
        let again: BTreeSet<String> = logs
            .iter()
            .filter(|(id, _)| **id != k.node)
            .flat_map(|(id, log)| {
                let from = k.logs_at_kill.get(id).copied().unwrap_or(0);
                let after =
                    String::from_utf8_lossy(&log.as_bytes()[from.min(log.len())..]).into_owned();
                regeneration_dispatches(&after, &name, "Recovered")
            })
            .filter(|id| k.held.contains(id))
            .collect();
        redispatched.push(again.len());
    }
    eprintln!(
        "regenerations held by each killed node and dispatched again by another after the \
         kill: {redispatched:?}"
    );
    assert!(
        !redispatched.is_empty() && redispatched.iter().all(|n| *n > 0),
        "unproven: no regeneration was dispatched again after a kill ({} kills, re-dispatched \
         per kill {redispatched:?}); seed {}",
        killed.len(),
        rng.seed
    );
    for label in &labels {
        let dir = cluster.state_dir(label);
        assert_store_used(&store, dir.to_str().expect("UTF-8 state dir"), &name);
    }
    assert_store_trusted(&store, &cluster);
    eprintln!(
        "regenerations_survive_kills: TRUSO_CHAOS_SEED={}: {} replies, {} compactions, {} \
         regenerations ({} with their view), {} views, {:.1} s",
        rng.seed,
        agents * REGEN_SAYS,
        all.compactions,
        all.regenerations,
        all.regenerated,
        all.views,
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
async fn previous_node_refuses_current_format_snapshots() {
    let _one = ONE_AT_A_TIME.lock().await;
    // A snapshot of every talker, all of this node's format, and a
    // watermark: the previous node checks the snapshots' versions before it
    // reads the journal.
    previous_node_refuses(
        "conv-prev-format",
        "1:10",
        |snaps| {
            snaps.snapshots.len() == REFUSAL_AGENTS
                && snaps
                    .snapshots
                    .iter()
                    .all(|(_, r)| r.format == SNAPSHOT_FORMAT)
                && snaps.watermark.is_some()
        },
        &format!(
            "has schema version 1 and format {SNAPSHOT_FORMAT}, newer than this node's schema \
             version 1 and format 1"
        ),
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
