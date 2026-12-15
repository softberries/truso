//! The M1 done-when test: three node processes share ten thousand counter
//! agents on 24 partitions while nodes are killed with SIGKILL, one at a time,
//! and replaced. No command may be lost or applied twice, every partition
//! of a killed node must be taken over within a bound, and no node the test
//! did not kill may stop.
//!
//! Store and batching are the defaults (decision 027): the redb store, with a
//! state directory per node (`TRUSO_STORE` overrides it, so the nightly
//! RocksDB run covers that store), and the library's batching default of at
//! most 64 commands or 5 ms (`TRUSO_BATCH`, inherited by the nodes, overrides
//! it). The liveness timeout (Kafka: group session timeout) is 6 s.
//!
//! A replacement node is a new process with a new node id. After an odd
//! numbered kill it opens the killed node's state directory, so it exercises
//! the trusted-store path; after an even numbered kill it gets a fresh one, so
//! it rebuilds its partitions from the journal.
//!
//! `TRUSO_CHAOS_AGENTS` (default 10,000) and `TRUSO_CHAOS_KILLS` (default 6)
//! shrink the test; the pull request workflow runs it with 1,000 and 2.
//! `TRUSO_TAKEOVER_BOUND_MS` replaces the takeover bound beyond the session
//! timeout (default 5,000 ms); the workflows loosen it on runners. Set
//! `TRUSO_CHAOS_SEED` to replay a run's random choices; the test prints the
//! seed it used.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{
    Follower, OutputCount, Step, all_outputs, assert_store_trusted, assert_store_used, field,
    fixture, setup, store,
};
use counter::{Cmd, Output};
use counter_values::last_values;
use rng::Rng;
use takeover::takeover_bound;
use tokio::task::JoinSet;
use truso_storage::{Storage, partition_for};
use truso_testkit::{CommandClient, JournalChecker, NodeHandle, ProcessCluster};

mod common;
mod counter_values;
mod rng;
mod takeover;

/// Partitions of both agent types' topics.
const PARTITIONS: i32 = 24;
/// Nodes running at any time.
const NODES: usize = 3;
/// Commands sent to each agent.
const COMMANDS_PER_AGENT: usize = 3;
/// Agents, unless `TRUSO_CHAOS_AGENTS` says otherwise.
const AGENTS: usize = 10_000;
/// Kills, unless `TRUSO_CHAOS_KILLS` says otherwise.
const KILLS: usize = 6;
/// Liveness timeout (Kafka: group session timeout) of the nodes: a killed
/// node keeps its partitions until it expires. 6 s is the broker's default
/// minimum.
const SESSION_TIMEOUT: Duration = Duration::from_secs(6);
/// Store used unless `TRUSO_STORE` names another (decision 027).
const DEFAULT_STORE: &str = "redb";
/// The stream lasts this long per kill, so that each kill, the takeover after
/// it and the wait for the cluster to settle fit in its share of the stream.
const STREAM_PER_KILL: Duration = Duration::from_secs(25);
/// Kills happen within this share of the stream (in commands sent).
const KILL_SHARE: f64 = 0.9;
/// The sender sends a slice of the stream this often.
const SEND_TICK: Duration = Duration::from_millis(100);
/// Longest wait for the cluster to settle, for probes to be answered (then
/// the bound is asserted on the measured times) and for the last outputs.
const WAIT: Duration = Duration::from_secs(180);
/// How often node logs are read while waiting for the cluster to settle.
const POLL: Duration = Duration::from_millis(200);
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Message of the runner's line for partitions given to a node.
const ASSIGNED: &str = "partitions assigned";
/// Message of the runner's line for partitions taken from a node.
const REVOKED: &str = "partitions revoked";

/// `name` from the environment as a number, else `default`.
fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|e| panic!("{name}={v:?} is not a number: {e}"))
    })
}

/// A running node and the state directory it opened.
struct Live {
    handle: NodeHandle,
    state_dir: String,
}

/// The partitions of `agent_type` that `log` says its node owns now: those
/// assigned and not revoked since (the group uses cooperative assignment, so
/// each line names only the partitions that changed hands).
fn owned(log: &str, agent_type: &str) -> BTreeSet<i32> {
    let mut owned = BTreeSet::new();
    for line in log.lines() {
        if field(line, "agent_type") != Some(agent_type) {
            continue;
        }
        let assigned = line.contains(ASSIGNED);
        if !assigned && !line.contains(REVOKED) {
            continue;
        }
        let list = field(line, "partitions").unwrap_or_else(|| panic!("no partitions: {line:?}"));
        for p in list.split(',').filter(|p| !p.trim().is_empty()) {
            let p: i32 = p.trim().parse().expect("partition number");
            if assigned {
                owned.insert(p);
            } else {
                owned.remove(&p);
            }
        }
    }
    owned
}

/// Waits until every live node owns at least one partition of `agent_type`
/// and together they own all of them: the group has settled.
///
/// # Panics
///
/// If that does not happen within [`WAIT`].
async fn wait_settled(cluster: &ProcessCluster, live: &[Live], agent_type: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        let owned: Vec<BTreeSet<i32>> = live
            .iter()
            .map(|n| owned(&cluster.log(&n.handle), agent_type))
            .collect();
        let all: BTreeSet<i32> = owned.iter().flatten().copied().collect();
        if owned.iter().all(|o| !o.is_empty()) && all.len() == PARTITIONS as usize {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the group did not settle within {WAIT:?}: live nodes own {owned:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Lines of a node's log shown when it stopped unexpectedly.
const LOG_TAIL: usize = 40;

/// Asserts that every node in `live` is still running: the test kills nodes
/// only through [`ProcessCluster::kill9`], so any other exit is a node that
/// stopped itself, for example with a fenced partition no rebalance took
/// over (decision 029). Shows the end of such a node's log.
///
/// # Panics
///
/// If a node in `live` has exited.
fn assert_all_running(cluster: &mut ProcessCluster, live: &[Live], seed: u64) {
    for n in live {
        if cluster.is_running(&n.handle) {
            continue;
        }
        let log = cluster.log(&n.handle);
        let lines: Vec<&str> = log.lines().collect();
        let tail = lines[lines.len().saturating_sub(LOG_TAIL)..].join("\n");
        panic!(
            "node {} exited although the test did not kill it; seed {seed}; \
             last {LOG_TAIL} log lines:\n{tail}",
            n.handle.id()
        );
    }
}

/// When each probe agent's latest value was read, by the test's clock.
type ProbeSeen = BTreeMap<String, (i64, Instant)>;

/// Follows the outputs topic and records when each probe agent's outputs
/// arrive.
struct Probes {
    seen: Follower<ProbeSeen>,
}

impl Probes {
    /// Starts following the outputs of agent type `name`; outputs of agents
    /// in `agents` are recorded.
    async fn follow(storage: &dyn Storage, name: &str, agents: BTreeSet<String>) -> Probes {
        let seen = Follower::follow(storage, name, ProbeSeen::new(), move |s, o| {
            if !agents.contains(&o.agent_id) {
                return false;
            }
            let at = Instant::now();
            let value = serde_json::from_slice::<Output>(&o.payload).unwrap().value;
            s.insert(o.agent_id, (value, at));
            true
        })
        .await;
        Probes { seen }
    }

    /// Waits until every agent in `agents` has output at least `value`, and
    /// returns when each of them reached it. Agents that did not within
    /// `within` are missing from the result.
    ///
    /// # Errors
    ///
    /// At once, with the reader's error, if the output reader has stopped:
    /// no probe can be answered after that.
    async fn wait_for(
        &mut self,
        agents: &[String],
        value: i64,
        within: Duration,
    ) -> Result<BTreeMap<String, Instant>, String> {
        let reached = |s: &ProbeSeen| {
            agents
                .iter()
                .all(|a| s.get(a).is_some_and(|(v, _)| *v >= value))
        };
        // On `Pending` the result below shows which agents did not answer.
        if let Step::ReaderStopped(error) = self.seen.wait_step(within, reached).await {
            return Err(error);
        }
        let seen = self.seen.get();
        Ok(agents
            .iter()
            .filter_map(|a| match seen.get(a) {
                Some((v, at)) if *v >= value => Some((a.clone(), *at)),
                _ => None,
            })
            .collect())
    }
}

/// One takeover: how long after a kill each partition answered its probe.
struct Takeover {
    kill: usize,
    node: u64,
    reused_dir: bool,
    sent_at_kill: usize,
    /// Per partition, from the kill to the probe's output.
    answered: Vec<Duration>,
}

impl Takeover {
    fn worst(&self) -> Duration {
        self.answered.iter().copied().max().unwrap_or_default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_ten_thousand_agents_survive_kills() {
    let started = Instant::now();
    let agents = env_usize("TRUSO_CHAOS_AGENTS", AGENTS);
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    // How long, beyond the session timeout, a partition may take to answer a
    // probe sent at a kill.
    let takeover_bound = takeover_bound();
    let total = agents * COMMANDS_PER_AGENT;
    let store = store(DEFAULT_STORE);
    let mut rng = Rng::new("three_nodes_ten_thousand_agents_survive_kills");
    let batch = std::env::var("TRUSO_BATCH").unwrap_or_else(|_| "default (64:5)".into());
    eprintln!(
        "{agents} agents, {total} commands, {kills} kills, store {store}, batch {batch}, \
         takeover bound {} ms beyond the session timeout",
        takeover_bound.as_millis()
    );

    let (storage, [name, echo]) = setup(["cluster", "cluster-echo"], PARTITIONS).await;

    // One probe agent per partition, found with the runtime's partitioner.
    let mut probe_of: BTreeMap<i32, String> = BTreeMap::new();
    for i in 0.. {
        let agent = format!("probe-{i}");
        probe_of
            .entry(partition_for(&agent, PARTITIONS))
            .or_insert(agent);
        if probe_of.len() == PARTITIONS as usize {
            break;
        }
    }
    let probe_agents: Vec<String> = probe_of.values().cloned().collect();
    let mut probes = Probes::follow(
        storage.as_ref(),
        &name,
        probe_agents.iter().cloned().collect(),
    )
    .await;
    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;

    // The stream: COMMANDS_PER_AGENT rounds over all agents, random amounts.
    let mut model: BTreeMap<String, i64> = BTreeMap::new();
    let mut stream = Vec::with_capacity(total);
    for _ in 0..COMMANDS_PER_AGENT {
        for a in 0..agents {
            let agent = format!("agent-{a}");
            let amount = rng.range(1, 10) as i64;
            *model.entry(agent.clone()).or_default() += amount;
            stream.push((agent, amount));
        }
    }
    // Kill points, in commands sent: one at a random point of each of `kills`
    // equal slots of the first KILL_SHARE of the stream.
    let slot = total as f64 * KILL_SHARE / kills as f64;
    let kill_points: Vec<usize> = (0..kills)
        .map(|i| ((i as f64 + rng.range(0, 1000) as f64 / 1000.0) * slot) as usize)
        .collect();
    eprintln!("kill points (commands sent): {kill_points:?}");

    let partitions = PARTITIONS.to_string();
    let session_ms = SESSION_TIMEOUT.as_millis().to_string();
    let env = |state_dir: &str| -> Vec<(String, String)> {
        [
            ("TRUSO_PARTITIONS", partitions.as_str()),
            ("TRUSO_COUNTER_NAME", name.as_str()),
            ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
            ("TRUSO_LIVENESS_TIMEOUT_MS", session_ms.as_str()),
            ("TRUSO_STORE", store.as_str()),
            ("TRUSO_STATE_DIR", state_dir),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
    };
    let mut cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
    let spawn = |cluster: &mut ProcessCluster, label: &str| -> Live {
        let dir = cluster.state_dir(label);
        let state_dir = dir.to_str().expect("UTF-8 state dir").to_owned();
        let env = env(&state_dir);
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        Live {
            handle: cluster.spawn(&env),
            state_dir,
        }
    };
    let mut live: Vec<Live> = (0..NODES)
        .map(|i| spawn(&mut cluster, &format!("n{i}")))
        .collect();
    let mut state_dirs: BTreeSet<String> = live.iter().map(|n| n.state_dir.clone()).collect();
    wait_settled(&cluster, &live, &name).await;
    eprintln!(
        "cluster settled after {:.1} s",
        started.elapsed().as_secs_f64()
    );

    // Sends the stream at an even pace over `kills` * STREAM_PER_KILL, a
    // slice every SEND_TICK, the slice's sends concurrently.
    let sent = Arc::new(AtomicUsize::new(0));
    let sender = {
        let client = Arc::new(CommandClient::new(Arc::clone(&storage), &name));
        let sent = Arc::clone(&sent);
        let ticks = (STREAM_PER_KILL * kills as u32).as_millis() / SEND_TICK.as_millis();
        let per_tick = total.div_ceil(ticks as usize);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SEND_TICK);
            for chunk in stream.chunks(per_tick) {
                tick.tick().await;
                let mut sends = JoinSet::new();
                for (agent, amount) in chunk.iter().cloned() {
                    let client = Arc::clone(&client);
                    sends.spawn(async move {
                        client.send_json(&agent, &Cmd::Add { amount }).await;
                    });
                }
                while let Some(r) = sends.join_next().await {
                    r.expect("send task");
                }
                sent.fetch_add(chunk.len(), Ordering::Relaxed);
            }
        })
    };

    // Each kill: wait for the cluster to settle and for the kill point, kill
    // a random node, start its replacement, then probe every partition.
    let probe_client = CommandClient::new(Arc::clone(&storage), &name);
    let mut takeovers = Vec::new();
    for (i, point) in kill_points.iter().enumerate() {
        let kill = i + 1;
        wait_settled(&cluster, &live, &name).await;
        assert_all_running(&mut cluster, &live, rng.seed);
        while sent.load(Ordering::Relaxed) < *point {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let victim = live.swap_remove(rng.range(0, live.len() as u64) as usize);
        let node = victim.handle.id();
        cluster.kill9(victim.handle);
        let killed_at = Instant::now();
        let sent_at_kill = sent.load(Ordering::Relaxed);
        let reused_dir = kill % 2 == 1;
        let replacement = if reused_dir {
            let label = Path::new(&victim.state_dir)
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix("state-"))
                .expect("state dir label")
                .to_owned();
            spawn(&mut cluster, &label)
        } else {
            spawn(&mut cluster, &format!("r{kill}"))
        };
        state_dirs.insert(replacement.state_dir.clone());
        live.push(replacement);
        for agent in &probe_agents {
            probe_client.send_json(agent, &Cmd::Add { amount: 1 }).await;
            *model.entry(agent.clone()).or_default() += 1;
        }
        let answered_at = probes
            .wait_for(&probe_agents, kill as i64, WAIT)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "kill {kill} (node {node}): the output reader stopped while probes were \
                     awaited: {error}; seed {}",
                    rng.seed
                )
            });
        let missing: Vec<&String> = probe_agents
            .iter()
            .filter(|a| !answered_at.contains_key(*a))
            .collect();
        assert!(
            missing.is_empty(),
            "kill {kill} (node {node}): probes of {missing:?} not answered within {WAIT:?}; \
             seed {}",
            rng.seed
        );
        let takeover = Takeover {
            kill,
            node,
            reused_dir,
            sent_at_kill,
            answered: probe_agents
                .iter()
                .map(|a| answered_at[a].duration_since(killed_at))
                .collect(),
        };
        eprintln!(
            "kill {kill}: node {node} at {sent_at_kill} commands sent ({}), worst takeover \
             {:.2} s, at {:.1} s",
            if reused_dir {
                "replacement reuses its state dir"
            } else {
                "replacement has a fresh state dir"
            },
            takeover.worst().as_secs_f64(),
            started.elapsed().as_secs_f64()
        );
        takeovers.push(takeover);
    }
    sender.await.unwrap();
    eprintln!("stream sent after {:.1} s", started.elapsed().as_secs_f64());

    // Every command and probe is answered once, and the history is clean.
    let expected = total + kills * PARTITIONS as usize;
    let handles: Vec<&NodeHandle> = live.iter().map(|n| &n.handle).collect();
    outputs
        .wait_for(expected, "all commands and probes", &mut cluster, &handles)
        .await;
    wait_settled(&cluster, &live, &name).await;
    assert_all_running(&mut cluster, &live, rng.seed);
    let outs = all_outputs(storage.as_ref(), &name, PARTITIONS).await;
    assert_eq!(
        outs.len(),
        expected,
        "an output is missing or was committed twice; seed {}",
        rng.seed
    );
    assert_eq!(
        last_values(&outs),
        model,
        "a final value differs from the model; seed {}",
        rng.seed
    );
    JournalChecker::check(storage.as_ref(), &name, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
    for dir in &state_dirs {
        assert_store_used(&store, dir, &name);
    }
    assert_store_trusted(&store, &cluster);

    // Takeover times, then the bound and the kill points.
    let bound = takeover_bound + SESSION_TIMEOUT;
    for t in &takeovers {
        let mut ms: Vec<u128> = t.answered.iter().map(Duration::as_millis).collect();
        ms.sort_unstable();
        eprintln!(
            "takeover after kill {} (node {}, {} dir, {} sent): worst {:.2} s, \
             per partition (ms, sorted) {ms:?}",
            t.kill,
            t.node,
            if t.reused_dir { "reused" } else { "fresh" },
            t.sent_at_kill,
            t.worst().as_secs_f64()
        );
    }
    let worst = takeovers
        .iter()
        .map(Takeover::worst)
        .max()
        .unwrap_or_default();
    eprintln!(
        "three_nodes_ten_thousand_agents_survive_kills: TRUSO_CHAOS_SEED={}: {expected} \
         outputs, {kills} kills, worst takeover {:.2} s ({:.2} s beyond the session timeout), \
         {:.1} s",
        rng.seed,
        worst.as_secs_f64(),
        worst.saturating_sub(SESSION_TIMEOUT).as_secs_f64(),
        started.elapsed().as_secs_f64()
    );
    for t in &takeovers {
        assert!(
            t.worst() <= bound,
            "kill {}: a partition took {:.2} s to answer, over the bound of {bound:?}; seed {}",
            t.kill,
            t.worst().as_secs_f64(),
            rng.seed
        );
        assert!(
            (t.sent_at_kill as f64) < total as f64 * KILL_SHARE,
            "kill {} came after {} of {total} commands were sent, past the first {}%: \
             the stream is too fast for the kills; seed {}",
            t.kill,
            t.sent_at_kill,
            KILL_SHARE * 100.0,
            rng.seed
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::tests::{follower, stopped};
    use tokio::sync::watch;

    #[tokio::test]
    async fn a_stopped_probe_reader_is_reported_at_once_with_its_error() {
        let (tx, _) = watch::channel(ProbeSeen::new());
        let mut probes = Probes {
            seen: follower(tx, Some("AllBrokersDown")),
        };
        stopped(&mut probes.seen).await;
        // Bounded, so a wait that ignores the stopped reader fails here
        // rather than after its full wait.
        let waited = tokio::time::timeout(
            Duration::from_secs(5),
            probes.wait_for(&["probe-0".to_owned()], 1, WAIT),
        )
        .await
        .expect("the wait did not end at once");
        assert_eq!(waited, Err("AllBrokersDown".to_owned()));
    }

    #[tokio::test]
    async fn answered_probes_are_returned() {
        let (tx, _) = watch::channel(ProbeSeen::new());
        let mut probes = Probes {
            seen: follower(tx.clone(), None),
        };
        let at = Instant::now();
        tx.send_modify(|s| {
            s.insert("probe-0".to_owned(), (2, at));
            s.insert("probe-1".to_owned(), (0, at));
        });
        let agents = ["probe-0".to_owned(), "probe-1".to_owned()];
        let answered = probes
            .wait_for(&agents, 1, Duration::from_millis(50))
            .await
            .unwrap();
        assert_eq!(answered, BTreeMap::from([("probe-0".to_owned(), at)]));
    }
}
