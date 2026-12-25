//! Timers and human waits with real node processes and real time: nodes
//! killed with SIGKILL while timers are due and firing, and the previous
//! release's node on a journal that holds timer records.
//!
//! The first test arms the chaos node's `waiter` agents (`src/waiter.rs`) in
//! a steady stream, each once: a few timers seconds apart and one wait. The
//! test answers the wait of every other agent, whose timeout is far beyond
//! the test ([`ANSWERED_TIMEOUT`]), so that its reply always wins; the other
//! waits time out. Each kill takes a node that has just sent a firing.
//! Every timer must then have exactly one fired output and every wait
//! exactly one outcome, and every node's cell must be the fold of its
//! journal. A firing is at least once, so a second one is allowed as a lone
//! rejected input.
//!
//! What the kills proved is read from the nodes' debug logs: for each kill,
//! timers whose `TimerScheduled` record the killed node committed (its
//! `transaction committed` line covers the record's command) and whose
//! firing only other nodes sent. The same `sending its firing` lines show
//! that no firing was sent before its due time: line and due time compare on
//! the node's own clock. The timestamps of journal records do not serve for
//! that: the backend stamps them, on a clock that is not the node's.
//!
//! `TRUSO_CHAOS_AGENTS` (default 1,000) and `TRUSO_CHAOS_KILLS` (default 4)
//! size the first test; `TRUSO_CHAOS_SEED` replays a run's random choices
//! (the test prints the seed it used).
//! `TRUSO_MAX_RESIDENT` runs it with at most that many agents of a
//! type in memory per partition, and checks that the nodes evicted agents
//! and read them back (`common/passivation.rs`). `TRUSO_IDLE_AFTER_MS`
//! with it also has agents evicted that are not used for that long, and
//! checks that some were.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use env_usize::env_usize;
use history::{assert_clean, journals, snapshots};
use mixed::{NO_SNAPSHOTS, Subject, previous_node_refuses};
use nodes::{Commits, Live, assert_all_running, log_of, logged_at, number, stop_all, wait_settled};
use passivation::{assert_passivation_happened, limit_for, node_logs};
use rng::Rng;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use truso_core::{AgentCell, AgentId, Envelope, Kind, WaitId, apply_journal};
use truso_storage::Storage;
use truso_testkit::{CommandClient, NodeHandle, ProcessCluster};
use waiter::{Cmd, Counts, Note, Waiter, What, timer_id};

#[path = "common/assignment.rs"]
mod assignment;
mod common;
#[path = "common/env_usize.rs"]
mod env_usize;
#[path = "common/history.rs"]
mod history;
#[path = "common/mixed.rs"]
mod mixed;
#[path = "common/nodes.rs"]
mod nodes;
#[path = "common/passivation.rs"]
mod passivation;
mod rng;
#[path = "common/settled.rs"]
mod settled;
mod takeover;
#[path = "../src/waiter.rs"]
mod waiter;

/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// The chaos node's variable that registers the waiter agent.
const WAITER_VARIABLE: &str = "TRUSO_WAITER_AGENT_NAME";
/// Partitions of the agent types of the kill test.
const PARTITIONS: i32 = 8;
/// Nodes running at any time in the kill test.
const NODES: usize = 2;
/// Waiters, unless `TRUSO_CHAOS_AGENTS` says otherwise.
const AGENTS: usize = 1_000;
/// Kills, unless `TRUSO_CHAOS_KILLS` says otherwise.
const KILLS: usize = 4;
/// Liveness timeout of the nodes: a killed node's partitions are free after
/// it (6 s is the broker's default minimum).
const LIVENESS_MS: &str = "6000";
/// Timers of each waiter.
const TIMERS: u32 = 2;
/// The first timer's delay and the time between two. The timers and the
/// wait of one waiter are due at different times, so agent and due time
/// name a firing in the logs.
const DELAY: Duration = Duration::from_secs(3);
/// Timeout of the waits left to time out.
const TIMEOUT: Duration = Duration::from_millis(4_500);
/// Timeout of the waits the test answers: longer than any run.
const ANSWERED_TIMEOUT: Duration = Duration::from_secs(60 * 60);
/// Every unit of work snapshots the agents it touches, so that the last
/// snapshot of each agent is its node's own cell after its last input.
const EVERY_RECORD: &str = "1:100000";
/// The stream of commands lasts this long per kill, so that each kill, the
/// takeover after it and the wait for the cluster to settle fit in its share.
const STREAM_PER_KILL: Duration = Duration::from_secs(25);
/// The stream's length without kills.
const STREAM_MIN: Duration = Duration::from_secs(10);
/// Kills happen within this share of the stream (in commands sent).
const KILL_SHARE: f64 = 0.9;
/// The sender sends a slice of the stream this often.
const SEND_TICK: Duration = Duration::from_millis(100);
/// How often node logs are read while a firing is awaited.
const POLL: Duration = Duration::from_millis(20);
/// How long the nodes run on after the last output awaited, for a duplicate
/// to show.
const QUIET: Duration = Duration::from_secs(3);
/// Message of the runner's debug line for a firing it sends.
const FIRING: &str = "sending its firing";
/// Held by each test for its whole run: the tests time node work on a shared
/// backend, so they run one at a time even without `--test-threads=1`.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// Whether the wait of the `i`-th waiter is answered by the test.
fn is_answered(i: usize) -> bool {
    i.is_multiple_of(2)
}

/// Waits until a node of `live` sends a firing of agent type `name` and
/// returns its index (a random one of those that did, if several did in the
/// same look). Only lines logged after the call count.
///
/// # Panics
///
/// If a node exits, or none sends a firing within `T`.
async fn firing_node(
    cluster: &mut ProcessCluster,
    live: &[Live],
    name: &str,
    rng: &mut Rng,
) -> usize {
    let lines = |cluster: &ProcessCluster| -> Vec<usize> {
        live.iter()
            .map(|n| {
                cluster
                    .log(&n.handle)
                    .lines()
                    .filter(|l| l.contains(FIRING) && field(l, "agent_type") == Some(name))
                    .count()
            })
            .collect()
    };
    let before = lines(cluster);
    let deadline = Instant::now() + T;
    loop {
        assert_all_running(cluster, live, rng.seed);
        let now = lines(cluster);
        let firing: Vec<usize> = (0..live.len()).filter(|&i| now[i] > before[i]).collect();
        if !firing.is_empty() {
            return firing[rng.range(0, firing.len() as u64) as usize];
        }
        assert!(
            Instant::now() < deadline,
            "no node sent a firing within {T:?}; seed {}",
            rng.seed
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Answers the first wait of each agent in `agents` as soon as its request
/// is committed; returns once all are answered.
async fn answer(storage: Arc<dyn Storage>, name: String, mut agents: BTreeSet<String>) {
    let client = CommandClient::new(Arc::clone(&storage), &name);
    let mut outputs = storage.outputs(&name).await.expect("open the outputs");
    while !agents.is_empty() {
        let out = outputs.next().await.expect("read an output");
        let value: Value = serde_json::from_slice(&out.payload).expect("a JSON output");
        let Some(wait) = value["wait"].as_str() else {
            continue;
        };
        if agents.remove(&out.agent_id) {
            client
                .reply(
                    &out.agent_id,
                    &WaitId(wait.to_owned()),
                    br#"{"approved":true}"#,
                )
                .await
                .expect("send a reply");
        }
    }
}

/// The nodes that sent each firing, by agent and due time, one entry per
/// send.
type Sends = BTreeMap<(String, i64), Vec<u64>>;

/// Reads the firings of agent type `name` from the logs of nodes `ids` of
/// `cluster`.
///
/// # Panics
///
/// If a node logged a firing before its due time: the line is written after
/// the node read its clock to find the firing due.
fn firings_sent(cluster: &ProcessCluster, ids: &BTreeSet<u64>, name: &str) -> Sends {
    let mut sends = Sends::default();
    for &id in ids {
        for line in log_of(cluster, id).lines() {
            if !line.contains(FIRING) || field(line, "agent_type") != Some(name) {
                continue;
            }
            let (at, due) = (logged_at(line), number(line, "due"));
            assert!(
                at >= due,
                "node {id} sent a firing {} ms before its due time: {line}",
                due - at
            );
            let agent = field(line, "agent").expect("the firing's agent");
            sends.entry((agent.to_owned(), due)).or_default().push(id);
        }
    }
    sends
}

/// The outputs of an agent, counted by what they are and the id they name.
type Outputs = BTreeMap<(&'static str, String), usize>;

/// Counts every committed output of agent type `name`, by agent.
async fn count_outputs(
    storage: &dyn Storage,
    name: &str,
    partitions: i32,
) -> BTreeMap<String, Outputs> {
    let mut by_agent: BTreeMap<String, Outputs> = BTreeMap::new();
    for out in all_outputs(storage, name, partitions).await {
        let value: Value = serde_json::from_slice(&out.payload).expect("a JSON output");
        let key = if let Some(wait) = value["wait"].as_str() {
            ("asked", wait.to_owned())
        } else {
            let note: Note = serde_json::from_value(value).expect("a waiter output");
            let what = match note.what {
                What::Fired => "fired",
                What::Answered => "answered",
                What::TimedOut => "timed_out",
            };
            (what, note.id)
        };
        *by_agent
            .entry(out.agent_id)
            .or_default()
            .entry(key)
            .or_default() += 1;
    }
    by_agent
}

/// The outputs of waiter `agent` after one `Arm` of `timers` timers: its
/// wait's request, each timer's firing and the wait's one outcome, each
/// once.
fn expected_outputs(agent: &str, timers: u32, outcome: &'static str) -> Outputs {
    let wait = format!("{agent}:w1");
    (1..=timers)
        .map(|i| ("fired", timer_id(i)))
        .chain([("asked", wait.clone()), (outcome, wait)])
        .map(|key| (key, 1))
        .collect()
}

/// The `due` of a `TimerScheduled` record.
fn due(env: &Envelope) -> i64 {
    let payload: Value = serde_json::from_slice(&env.payload).expect("a JSON payload");
    payload["due"].as_i64().expect("a due time")
}

#[tokio::test(flavor = "multi_thread")]
async fn timers_and_waits_survive_kills() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let agents = env_usize("TRUSO_CHAOS_AGENTS", AGENTS);
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    let store = store("redb");
    let limit = limit_for(&store, agents);
    let mut rng = Rng::new("timers_and_waits_survive_kills");
    let seed = rng.seed;
    let (storage, [name, counter, echo]) =
        setup(["waits", "waits-counter", "waits-echo"], PARTITIONS).await;
    let waiters: Vec<String> = (0..agents).map(|i| format!("waiter-{i}")).collect();
    // One kill at a random point of each of `kills` equal slots.
    let slot = agents as f64 * KILL_SHARE / kills as f64;
    let kill_points: Vec<usize> = (0..kills)
        .map(|i| ((i as f64 + rng.range(0, 1000) as f64 / 1000.0) * slot) as usize)
        .collect();
    eprintln!("{agents} waiters, {kills} kills at commands sent {kill_points:?}, store {store}");

    let mut cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
    eprintln!("node logs in {}", cluster.log_dir().display());
    let partitions = PARTITIONS.to_string();
    let mut ids: BTreeSet<u64> = BTreeSet::new();
    let mut labels: BTreeSet<String> = BTreeSet::new();
    let mut spawn = |cluster: &mut ProcessCluster, label: String| -> Live {
        let dir = cluster.state_dir(&label);
        let handle = cluster.spawn(&[
            ("TRUSO_PARTITIONS", partitions.as_str()),
            (WAITER_VARIABLE, name.as_str()),
            ("TRUSO_COUNTER_NAME", counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
            ("TRUSO_LIVENESS_TIMEOUT_MS", LIVENESS_MS),
            ("TRUSO_SNAPSHOTS", EVERY_RECORD),
            ("TRUSO_STORE", store.as_str()),
            ("TRUSO_STATE_DIR", dir.to_str().expect("UTF-8 state dir")),
            // The lines `Commits`, `firings_sent` and `passivation` read.
            ("RUST_LOG", "info,truso_runtime::runner=debug"),
        ]);
        ids.insert(handle.id());
        labels.insert(label.clone());
        Live { handle, label }
    };
    let mut live: Vec<Live> = (0..NODES)
        .map(|i| spawn(&mut cluster, format!("n{i}")))
        .collect();
    wait_settled(&mut cluster, &live, &name, PARTITIONS, seed).await;

    // The stream arms each waiter once, at an even pace; the replies go out
    // as the requests are committed.
    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;
    let answered: BTreeSet<String> = (0..agents)
        .filter(|i| is_answered(*i))
        .map(|i| waiters[i].clone())
        .collect();
    let answers = tokio::spawn(answer(Arc::clone(&storage), name.clone(), answered));
    let stream = (STREAM_PER_KILL * kills as u32).max(STREAM_MIN);
    let sent = Arc::new(AtomicUsize::new(0));
    let sender = {
        let client = Arc::new(CommandClient::new(Arc::clone(&storage), &name));
        let (sent, waiters) = (Arc::clone(&sent), waiters.clone());
        let ticks = (stream.as_millis() / SEND_TICK.as_millis()) as usize;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SEND_TICK);
            let mut next = 0;
            for t in 1..=ticks {
                tick.tick().await;
                let mut sends = JoinSet::new();
                while next < waiters.len() * t / ticks {
                    let (client, agent) = (Arc::clone(&client), waiters[next].clone());
                    let timeout = if is_answered(next) {
                        ANSWERED_TIMEOUT
                    } else {
                        TIMEOUT
                    };
                    let arm = Cmd::Arm {
                        timers: TIMERS,
                        delay_ms: DELAY.as_millis() as u64,
                        timeout_ms: timeout.as_millis() as u64,
                    };
                    sends.spawn(async move { client.send_json(&agent, &arm).await });
                    next += 1;
                }
                while let Some(r) = sends.join_next().await {
                    r.expect("send task");
                }
                sent.store(next, Ordering::Relaxed);
            }
        })
    };

    // Each kill: wait for the cluster to settle and for the kill point, then
    // kill a node that has just sent a firing and start its replacement, on
    // the killed node's state directory after an odd numbered kill and on a
    // fresh one after an even numbered kill.
    let mut killed: Vec<u64> = Vec::new();
    for (i, point) in kill_points.iter().enumerate() {
        let kill = i + 1;
        wait_settled(&mut cluster, &live, &name, PARTITIONS, seed).await;
        while sent.load(Ordering::Relaxed) < *point {
            assert!(!sender.is_finished(), "the sender stopped early");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let index = firing_node(&mut cluster, &live, &name, &mut rng).await;
        let victim = live.swap_remove(index);
        let node = victim.handle.id();
        cluster.kill9(victim.handle);
        killed.push(node);
        let at = sent.load(Ordering::Relaxed);
        eprintln!(
            "kill {kill}: node {node} at {at} of {agents} commands sent, at {:.1} s",
            started.elapsed().as_secs_f64()
        );
        assert!(
            at < agents,
            "kill {kill} came after the stream ended; seed {seed}"
        );
        let label = if kill % 2 == 1 {
            victim.label
        } else {
            format!("r{kill}")
        };
        live.push(spawn(&mut cluster, label));
    }
    sender.await.expect("the sender failed");

    // Per waiter: its wait's request, a firing per timer, one outcome.
    let expected = agents * (TIMERS as usize + 2);
    let handles: Vec<&NodeHandle> = live.iter().map(|n| &n.handle).collect();
    outputs
        .wait_for(expected, "every output", &mut cluster, &handles)
        .await;
    tokio::time::timeout(T, answers)
        .await
        .expect("the answers did not end")
        .expect("the answers failed");
    tokio::time::sleep(QUIET).await;
    wait_settled(&mut cluster, &live, &name, PARTITIONS, seed).await;
    // Stopped, so that the journals and the snapshots read below are of the
    // same moment.
    stop_all(&mut cluster, live, seed);
    assert_eq!(killed.len(), kills, "kills performed; seed {seed}");

    // Every timer fired once, every wait had its one outcome, and nothing
    // else was emitted.
    let mut by_agent = count_outputs(storage.as_ref(), &name, PARTITIONS).await;
    let wrong: Vec<(&String, Outputs)> = waiters
        .iter()
        .enumerate()
        .filter_map(|(i, agent)| {
            let outcome = if is_answered(i) {
                "answered"
            } else {
                "timed_out"
            };
            let got = by_agent.remove(agent).unwrap_or_default();
            (got != expected_outputs(agent, TIMERS, outcome)).then_some((agent, got))
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "{} waiters with a missing, duplicated or wrong output, the first (agent, outputs): \
         {:?}; seed {seed}",
        wrong.len(),
        &wrong[..wrong.len().min(10)]
    );
    assert!(
        by_agent.is_empty(),
        "outputs of unknown agents: {by_agent:?}"
    );

    // The history is clean, and each journal folds to the cell its last
    // node held: the committed snapshot, as recovery opens it.
    assert_clean(storage.as_ref(), &name, PARTITIONS).await;
    let journals = journals(storage.as_ref(), &name, PARTITIONS).await;
    assert_eq!(journals.len(), agents, "waiters with a journal");
    let mut cells = BTreeMap::new();
    for p in 0..PARTITIONS {
        cells.extend(snapshots(storage.as_ref(), &name, p).await.snapshots);
    }
    let mut rejected: BTreeMap<String, usize> = BTreeMap::new();
    for (i, agent) in waiters.iter().enumerate() {
        let records = &journals[agent];
        let mut fold = AgentCell::<Waiter>::default();
        for env in records {
            apply_journal(&mut fold, env)
                .unwrap_or_else(|e| panic!("{agent}: seq {} does not fold: {e}", env.seq));
            if env.kind() == Kind::InputRejected {
                *rejected
                    .entry(env.reason.clone().unwrap_or_default())
                    .or_default() += 1;
            }
        }
        let counts = Counts {
            fired: TIMERS,
            answered: u32::from(is_answered(i)),
            timed_out: u32::from(!is_answered(i)),
        };
        assert_eq!(fold.state, counts, "{agent}: the fold has other counts");
        assert!(
            fold.timers.is_empty() && fold.waits.is_empty(),
            "{agent}: the fold still holds a timer or an open wait"
        );
        let snapshot = cells
            .remove(agent)
            .unwrap_or_else(|| panic!("{agent} has no snapshot"));
        let cell =
            truso_runtime::golden::restore::<Waiter>(&AgentId::from(agent.as_str()), snapshot)
                .expect("the snapshot opens")
                .expect("the snapshot is at the node's schema version");
        assert!(
            cell == fold,
            "{agent}: the node's cell is not the fold of its journal (next seq {} and {}); \
             seed {seed}",
            cell.next_seq,
            fold.next_seq
        );
    }
    // Only a firing sent more than once may be rejected.
    assert!(
        rejected
            .keys()
            .all(|r| r == "timer_not_pending" || r == "wait_not_open"),
        "inputs rejected, by reason: {rejected:?}; seed {seed}"
    );
    for label in &labels {
        let dir = cluster.state_dir(label);
        assert_store_used(&store, dir.to_str().expect("UTF-8 state dir"), &name);
    }
    assert_store_trusted(&store, &cluster);

    // Every firing that was accepted had been sent by a node, at or after
    // its due time (`firings_sent`). For each kill, timers the killed node
    // scheduled were fired by other nodes only.
    let commits = Commits::read(&cluster, &ids, &name);
    let sends_of = firings_sent(&cluster, &ids, &name);
    let mut moved: BTreeMap<u64, usize> = killed.iter().map(|id| (*id, 0)).collect();
    for (agent, records) in &journals {
        for env in records.iter().filter(|e| e.kind() == Kind::TimerScheduled) {
            let senders = sends_of
                .get(&(agent.clone(), due(env)))
                .unwrap_or_else(|| panic!("{agent}: a timer fired that no node sent; seed {seed}"));
            if let Some(scheduler) = commits.of(env).map(|(node, _)| node)
                && !senders.contains(&scheduler)
                && let Some(n) = moved.get_mut(&scheduler)
            {
                *n += 1;
            }
        }
    }
    let sends: usize = sends_of.values().map(Vec::len).sum();
    eprintln!(
        "timers_and_waits_survive_kills: TRUSO_CHAOS_SEED={seed}: {expected} outputs, {} kills, \
         {sends} firings sent for {} timers and timeouts, inputs rejected {rejected:?}, timers \
         scheduled by each killed node and fired by another {moved:?}, {:.1} s",
        killed.len(),
        sends_of.len(),
        started.elapsed().as_secs_f64()
    );
    // Under a limit, agents were evicted and read back.
    if let Some(limit) = limit {
        let logs = node_logs(cluster.log_dir(), NODES);
        assert_passivation_happened(&logs, &name, limit, agents, seed);
    }
    assert!(
        !moved.is_empty() && moved.values().all(|n| *n > 0),
        "unproven: not every kill moved a timer to another node ({} kills, timers scheduled by \
         each killed node and fired by another {moved:?}); seed {seed}",
        killed.len()
    );
}

/// The waiter, as the refusal test runs it: each command schedules one timer
/// and opens one wait, both due before the next.
const WAITER: Subject = Subject {
    variable: WAITER_VARIABLE,
    command: |_, _, _| {
        let arm = json!({"Arm": {"timers": 1, "delay_ms": 200, "timeout_ms": 300}});
        (arm, timer_id(1))
    },
    // The wait's request, the firing and the timeout.
    outputs: 3,
    unknown: Kind::TimerScheduled,
};

#[tokio::test(flavor = "multi_thread")]
async fn previous_node_refuses_timer_records() {
    let _one = ONE_AT_A_TIME.lock().await;
    // No snapshot and no watermark: the previous node replays the journal
    // and meets the first timer record.
    let run = previous_node_refuses(
        "waits-prev-records",
        WAITER,
        NO_SNAPSHOTS,
        |snaps| snaps.snapshots.is_empty() && snaps.watermark.is_none(),
        "unsupported journal record: unknown kind 21",
    )
    .await;
    // Each command, before the refusal and after it, had its outputs once.
    let by_agent = count_outputs(run.storage.as_ref(), &run.name, run.partitions).await;
    assert_eq!(by_agent.len(), run.sent.len(), "agents with outputs");
    for (agent, sent) in &run.sent {
        let mut expected = Outputs::from([(("fired", timer_id(1)), sent.len())]);
        for n in 1..=sent.len() {
            let wait = format!("{agent}:w{n}");
            expected.insert(("asked", wait.clone()), 1);
            expected.insert(("timed_out", wait), 1);
        }
        assert_eq!(by_agent[agent], expected, "{agent}: outputs");
    }
}
