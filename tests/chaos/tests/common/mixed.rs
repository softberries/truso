//! Mixed-version tests: this release's chaos node and the previous
//! release's ([`prev_node`]) on one agent type ([`Mixed`]), and the check
//! that the previous node refuses what this one writes
//! ([`previous_node_refuses`]). Used by `conversation.rs`, `messages.rs`
//! and `waits.rs`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use truso_core::{Envelope, Kind};
use truso_storage::{PartitionSnapshots, Storage};
use truso_testkit::{CommandClient, NodeHandle, ProcessCluster};

use crate::common::{OutputCount, T, fixture, setup, store};
use crate::history::{assert_clean, partition_journal, snapshots};
use crate::takeover::takeover_bound;

#[path = "prev_node.rs"]
mod prev_node;

/// The node binary of this release: `chaos_node`.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Liveness timeout of the nodes: a killed node's partitions are free after
/// it (6 s is the broker's default minimum).
const LIVENESS: Duration = Duration::from_secs(6);
/// Time a node may take, beyond that, to start and to open its partitions.
const STARTUP: Duration = Duration::from_secs(10);
/// How often the snapshots are looked at.
const POLL: Duration = Duration::from_millis(100);
/// A snapshot policy that never snapshots in these tests: no agent gets a
/// million records, and no watermark moves by a quarter of the lag.
pub const NO_SNAPSHOTS: &str = "1000000:1000000000000";

/// The agent type of a mixed-version test, as this release's nodes run it.
#[derive(Clone, Copy)]
pub struct Subject {
    /// The variable that registers it with the chaos node, its value the
    /// agent type's name.
    pub variable: &'static str,
    /// The `n`-th command (from 0) to an agent of the type named `name`, and
    /// a text that the journal records it leads to hold and no node may log.
    pub command: fn(name: &str, agent: &str, n: usize) -> (Value, String),
    /// How many outputs each command leads to.
    pub outputs: usize,
    /// A kind of record it writes that the previous node does not know.
    pub unknown: Kind,
}

/// One mixed-version test's agent types and nodes: this release's chaos
/// node and the previous release's, each in a cluster of its own.
pub struct Mixed {
    /// Storage of the test's clients and readers.
    pub storage: Arc<dyn Storage>,
    /// Partitions of every agent type.
    pub partitions: i32,
    /// The agent type this release's nodes run besides the counter and the
    /// echo-LLM agent.
    subject: Subject,
    /// The subject's name; the previous node runs its echo-LLM agent under
    /// it.
    pub name: String,
    /// The counter agent type's name.
    pub counter: String,
    /// The echo-LLM agent type's name.
    pub echo: String,
    /// The state store of every node.
    pub store: String,
    /// Nodes of this release.
    pub new: ProcessCluster,
    /// Nodes of the previous release.
    pub prev: ProcessCluster,
    client: CommandClient,
    /// The text of each command sent to each of the subject's agents, in
    /// order.
    pub sent: BTreeMap<String, Vec<String>>,
}

impl Mixed {
    /// Sets up the agent types under names unique to this run; builds the
    /// previous node if needed.
    pub async fn new(prefix: &str, partitions: i32, subject: Subject) -> Mixed {
        let (storage, [name, counter, echo]) = setup(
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
        let client = CommandClient::new(Arc::clone(&storage), &name);
        Mixed {
            storage,
            partitions,
            subject,
            name,
            counter,
            echo,
            store: store("redb"),
            new,
            prev,
            client,
            sent: BTreeMap::new(),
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

    /// Starts a node of this release, running the subject, on the state
    /// directory of logical node `label`.
    pub fn spawn_new(&mut self, label: &str, snapshots: &str) -> NodeHandle {
        let dir = self.new.state_dir(label);
        let dir = dir.to_str().expect("UTF-8 state dir").to_owned();
        let partitions = self.partitions.to_string();
        let mut env = self.env(&dir, snapshots, &self.echo);
        env.push(("TRUSO_PARTITIONS", &partitions));
        env.push((self.subject.variable, &self.name));
        let env: Vec<(String, String)> = env
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.new.spawn(&env)
    }

    /// Starts a node of the previous release on the state directory of
    /// logical node `label`, running its echo-LLM agent under `echo`.
    pub fn spawn_prev(&mut self, label: &str, snapshots: &str, echo: &str) -> NodeHandle {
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

    /// Sends the next command to each of `agents` and waits until `outputs`
    /// has every output of the commands sent so far, `node` doing the work.
    async fn round(&mut self, agents: &[String], outputs: &mut OutputCount, node: &NodeHandle) {
        for agent in agents {
            let sent = self.sent.entry(agent.clone()).or_default();
            let (command, text) = (self.subject.command)(&self.name, agent, sent.len());
            sent.push(text);
            self.client.send_json(agent, &command).await;
        }
        let commands: usize = self.sent.values().map(Vec::len).sum();
        let n = commands * self.subject.outputs;
        outputs
            .wait_for(n, "the round's outputs", &mut self.new, &[node])
            .await;
    }

    /// The subject's committed journal, partition by partition.
    async fn journal(&self) -> Vec<Vec<(i64, Envelope)>> {
        let mut all = Vec::new();
        for p in 0..self.partitions {
            all.push(partition_journal(self.storage.as_ref(), &self.name, p).await);
        }
        all
    }
}

/// Agents of the refusal tests.
pub const REFUSAL_AGENTS: usize = 5;
/// Rounds of one command per agent before the previous node starts.
const REFUSAL_ROUNDS: usize = 4;

/// The refusal tests: this node's agents of `subject` get
/// [`REFUSAL_ROUNDS`] commands each under snapshot policy `policy`; `ready`
/// checks the snapshots it left on the subject's one partition. The previous
/// node, running its echo-LLM agent under the subject's name, takes the
/// partition from the killed node and must exit with a failure, its log
/// holding `refusal` and no command's text, the journal unchanged. This node
/// then resumes and answers one more command each. Returns the run, whose
/// history is clean, for the caller to check the outputs.
pub async fn previous_node_refuses(
    prefix: &str,
    subject: Subject,
    policy: &str,
    ready: impl Fn(&PartitionSnapshots) -> bool,
    refusal: &str,
) -> Mixed {
    let mut run = Mixed::new(prefix, 1, subject).await;
    let agents: Vec<String> = (0..REFUSAL_AGENTS).map(|a| format!("agent-{a}")).collect();
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.name).await;

    let a = run.spawn_new("a", policy);
    for _ in 0..REFUSAL_ROUNDS {
        run.round(&agents, &mut outputs, &a).await;
    }
    let deadline = Instant::now() + T;
    loop {
        let snaps = snapshots(run.storage.as_ref(), &run.name, 0).await;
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
        records.iter().any(|env| env.kind() == subject.unknown),
        "the agents wrote no {:?} record",
        subject.unknown
    );

    // The previous node takes the partition from the killed node, and
    // refuses it.
    let name = run.name.clone();
    let prev = run.spawn_prev("prev", policy, &name);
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
    let texts = run.sent.iter().flat_map(|(agent, texts)| {
        let rounds = texts.iter().enumerate();
        rounds.map(move |(round, text)| (agent, round, text))
    });
    for (agent, round, text) in texts {
        let held = records
            .iter()
            .any(|env| String::from_utf8_lossy(&env.payload).contains(text.as_str()));
        assert!(
            held,
            "the journal holds no record of the text of {agent}'s command {round}: the check \
             proves nothing"
        );
        assert!(
            !log.contains(text.as_str()),
            "the previous node's log holds the text of {agent}'s command {round}"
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
    run.round(&agents, &mut outputs, &a).await;
    assert_clean(run.storage.as_ref(), &run.name, run.partitions).await;
    assert!(run.new.is_running(&a), "this node exited after it resumed");
    run
}

/// Each snapshot's agent, `next_seq` and format, and the watermark, for a
/// failure message.
pub fn summary(snaps: &PartitionSnapshots) -> (Vec<(String, u64, u32)>, Option<i64>) {
    let all = snaps
        .snapshots
        .iter()
        .map(|(agent, r)| (agent.clone(), r.next_seq, r.format))
        .collect();
    (all, snaps.watermark)
}
