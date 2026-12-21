//! Schema evolution (M3b) across node versions, with real node processes:
//! the chaos node's `versioned` agent runs at schema version 1 or 2 (see
//! `chaos_node.rs`), nodes of both versions share one journal, and old nodes
//! are killed and started again.
//!
//! The first test shows that a node refuses what a newer node wrote and the
//! newer node resumes where it left off; the second, that a call pending when
//! the cluster is upgraded is resolved exactly once, the newer nodes reading
//! the older events through the upcaster.
//!
//! Amounts and answers are made to be recognised: every amount is a number
//! of seven digits that appears in no other text of a run, and every answer
//! of the fake LLM carries a marker. A refusal's log that holds none of them
//! (checked against what the journal holds, so that the strings are known to
//! be the payloads) leaked no payload.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use serde::Deserialize;
use serde_json::{Value, json};
use takeover::takeover_bound;
use truso_core::{Envelope, Kind};
use truso_storage::Storage;
use truso_testkit::{
    CommandClient, JournalChecker, NodeHandle, ProcessCluster, Reply, ScriptedServer,
};

mod common;
mod takeover;

/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// The snapshot policy of every node, `<every>:<max_lag>`: an agent is
/// snapshotted every few commands, so that both versions leave snapshots.
const POLICY: &str = "5:40";
/// The liveness timeout of the nodes: a killed node's partitions are free
/// after it (6 s is the broker's default minimum).
const LIVENESS: Duration = Duration::from_secs(6);
/// Time a node may take, beyond that, to start and to open its partitions.
const STARTUP: Duration = Duration::from_secs(10);
/// How often a node's log or the fake LLM is looked at while waiting.
const POLL: Duration = Duration::from_millis(100);
/// Message of the line logged when a partition has been opened.
const RECOVERED: &str = "partition recovered";
/// The text every answer of the fake LLM starts with.
const ANSWER: &str = "answer-of-";

/// The state the `versioned` agent emits after each command and answer.
#[derive(Deserialize, Debug, PartialEq)]
struct Reported {
    total: i64,
    answers: Vec<String>,
}

/// One test's agent types, nodes and model of the commands sent.
struct Run {
    storage: Arc<dyn Storage>,
    partitions: i32,
    /// The versioned agent type's name.
    versioned: String,
    counter: String,
    echo: String,
    /// The state store the nodes are given.
    store: String,
    cluster: ProcessCluster,
    client: CommandClient,
    /// The amounts sent to each agent, in order.
    model: BTreeMap<String, Vec<i64>>,
}

impl Run {
    /// Sets up the storage of the three agent types the nodes run, under
    /// names unique to this run.
    async fn new(prefix: &str, partitions: i32) -> Run {
        let (storage, [versioned, counter, echo]) = setup(
            [
                prefix,
                &format!("{prefix}-counter"),
                &format!("{prefix}-echo"),
            ],
            partitions,
        )
        .await;
        let cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
        eprintln!("{prefix}: node logs in {}", cluster.log_dir().display());
        let client = CommandClient::new(Arc::clone(&storage), &versioned);
        Run {
            storage,
            partitions,
            versioned,
            counter,
            echo,
            store: store("redb"),
            cluster,
            client,
            model: BTreeMap::new(),
        }
    }

    /// Starts a node running the versioned agent at schema version
    /// `schema`, with the state directory of logical node `label` and
    /// `extra` added to its environment.
    fn spawn(&mut self, label: &str, schema: u32, extra: &[(&str, &str)]) -> NodeHandle {
        let state_dir = self.state_dir(label);
        let partitions = self.partitions.to_string();
        let schema = schema.to_string();
        let mut env = vec![
            ("TRUSO_STORE", self.store.as_str()),
            ("TRUSO_STATE_DIR", state_dir.as_str()),
            ("TRUSO_PARTITIONS", partitions.as_str()),
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
            ("TRUSO_COUNTER_NAME", self.counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", self.echo.as_str()),
            ("TRUSO_VERSIONED_AGENT_NAME", self.versioned.as_str()),
            ("TRUSO_VERSIONED_SCHEMA", schema.as_str()),
            ("TRUSO_SNAPSHOTS", POLICY),
            ("RUST_LOG", "info,truso_runtime=debug"),
        ];
        env.extend_from_slice(extra);
        self.cluster.spawn(&env)
    }

    /// Sends `Add { amount }` to `agent` and records it in the model.
    async fn add(&mut self, agent: &str, amount: i64) {
        self.client
            .send_json(agent, &json!({"Add": {"amount": amount}}))
            .await;
        self.model.entry(agent.to_owned()).or_default().push(amount);
    }

    /// Asks every agent of `agents` to report its state.
    async fn report(&self, agents: &[String]) {
        for agent in agents {
            self.client.send_json(agent, &json!("Report")).await;
        }
    }

    /// The committed journal of partition `p`, with offsets.
    async fn journal(&self, p: i32) -> Vec<(i64, Envelope)> {
        tokio::time::timeout(
            T,
            self.storage.reader().read_partition(&self.versioned, p, 0),
        )
        .await
        .expect("the journal read did not reach the end")
        .unwrap()
    }

    /// Every record of the committed journal, partition by partition.
    async fn whole_journal(&self) -> Vec<Envelope> {
        let mut all = Vec::new();
        for p in 0..self.partitions {
            all.extend(self.journal(p).await.into_iter().map(|(_, env)| env));
        }
        all
    }

    /// The last state each agent emitted, by seq: the one that a `Report`
    /// sent last gives.
    async fn last_reports(&self) -> BTreeMap<String, Reported> {
        let mut last: BTreeMap<String, (u64, Reported)> = BTreeMap::new();
        for out in all_outputs(self.storage.as_ref(), &self.versioned, self.partitions).await {
            let reported: Reported = serde_json::from_slice(&out.payload).expect("an output");
            let newer = last
                .get(&out.agent_id)
                .is_none_or(|(seq, _)| out.seq > *seq);
            if newer {
                last.insert(out.agent_id, (out.seq, reported));
            }
        }
        last.into_iter().map(|(a, (_, r))| (a, r)).collect()
    }

    /// The state directory of logical node `label`.
    fn state_dir(&self, label: &str) -> String {
        let dir = self.cluster.state_dir(label);
        dir.to_str().expect("UTF-8 state dir").to_owned()
    }

    /// Asserts that the journal checker finds the history clean.
    async fn assert_clean(&self) {
        let check = JournalChecker::check(self.storage.as_ref(), &self.versioned, self.partitions);
        tokio::time::timeout(T, check)
            .await
            .expect("the check did not end")
            .unwrap()
            .assert_clean();
    }
}

/// The agents of the first test.
fn agents(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("agent-{i}")).collect()
}

/// The amount of the `k`-th command of a run: seven digits, none of them
/// in the text of anything else a node logs or says.
fn amount(k: usize) -> i64 {
    4_200_000 + 7 * k as i64
}

/// Sends `n` commands, the next ones of the run, round robin over `agents`.
async fn send_adds(run: &mut Run, agents: &[String], n: usize) {
    let sent = run.model.values().map(Vec::len).sum::<usize>();
    for k in sent..sent + n {
        run.add(&agents[k % agents.len()], amount(k)).await;
    }
}

/// The agent's outputs, by seq, that its `Add` commands emitted, and one
/// `Report` after them, must be the running sums of the amounts sent to it.
async fn assert_state_equals_sums(run: &Run, agents: &[String]) {
    let mut outs: BTreeMap<String, Vec<(u64, Reported)>> = BTreeMap::new();
    for out in all_outputs(run.storage.as_ref(), &run.versioned, run.partitions).await {
        let reported = serde_json::from_slice(&out.payload).expect("an output");
        outs.entry(out.agent_id)
            .or_default()
            .push((out.seq, reported));
    }
    let last = run.last_reports().await;
    for agent in agents {
        let amounts = &run.model[agent];
        let mut outs = outs.remove(agent).expect("outputs of the agent");
        outs.sort_by_key(|(seq, _)| *seq);
        let totals: Vec<i64> = outs.iter().map(|(_, r)| r.total).collect();
        let mut sums: Vec<i64> = amounts
            .iter()
            .scan(0, |sum, a| {
                *sum += a;
                Some(*sum)
            })
            .collect();
        // The report after the last command.
        sums.push(*sums.last().expect("an amount"));
        assert_eq!(
            totals, sums,
            "the totals {agent} emitted are not the running sums of its amounts"
        );
        assert_eq!(last[agent].total, amounts.iter().sum::<i64>(), "{agent}");
    }
}

#[tokio::test]
async fn old_node_refuses_a_partition_with_newer_records_and_the_new_node_resumes() {
    let mut run = Run::new("schema-refuse", 1).await;
    let agents = agents(10);
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.versioned).await;

    // Node A, schema version 1, accepts 51 commands.
    let a = run.spawn("a", 1, &[]);
    send_adds(&mut run, &agents, 50).await;
    outputs
        .wait_for(50, "50 commands by node A", &mut run.cluster, &[&a])
        .await;
    // One more, in a later transaction: node A writes a transaction's state
    // to its store before it takes the next commands, so once this output
    // is out, A's store holds the records of the first 50 and A, started
    // again on it, takes the store path. Killed between a commit and its
    // store write with an empty store, A would recover from the snapshots
    // instead, and refuse B's snapshot rather than B's journal records.
    send_adds(&mut run, &agents, 1).await;
    outputs
        .wait_for(51, "one more command by node A", &mut run.cluster, &[&a])
        .await;
    let v1_records = run.journal(0).await.len();

    // Node B, schema version 2, takes the partition from the killed A and
    // accepts 50 more.
    let b = run.spawn("b", 2, &[]);
    run.cluster.kill9(a);
    send_adds(&mut run, &agents, 50).await;
    outputs
        .wait_for(101, "50 more commands by node B", &mut run.cluster, &[&b])
        .await;
    wait_for_snapshot_at(&run, 2).await;
    let journal = run.journal(0).await;
    let first_v2 = journal
        .iter()
        .position(|(_, env)| env.schema_version == 2)
        .expect("node B wrote no record at schema version 2");
    assert!(
        first_v2 >= v1_records,
        "a record at schema version 2 among those node A left: {first_v2} < {v1_records}"
    );

    // Node A again takes the partition, once B is gone, and refuses it.
    let a = run.spawn("a", 1, &[]);
    run.cluster.kill9(b);
    let bound = LIVENESS + takeover_bound() + STARTUP;
    let started = Instant::now();
    let log_file = run.cluster.log_dir().join(format!("node-{}.log", a.id()));
    let status = run.cluster.wait_exit(a, bound);
    let log = std::fs::read_to_string(log_file).expect("read node A's log");
    assert!(
        !status.success(),
        "node A exited with success after {:?}:\n{log}",
        started.elapsed()
    );
    // Node A restarted on its own state directory: its store is valid, and
    // the journal's tail refuses it, not a snapshot.
    assert!(
        log.contains("journal record has schema version 2, newer than this node's 1"),
        "node A's log does not refuse a journal record of schema version 2:\n{log}"
    );
    assert_no_payload(&log, &journal);
    assert_eq!(
        run.journal(0).await,
        journal,
        "the journal changed while node A refused it"
    );

    // Node B again resumes.
    let b = run.spawn("b", 2, &[]);
    send_adds(&mut run, &agents, 10).await;
    outputs
        .wait_for(111, "10 more commands by node B", &mut run.cluster, &[&b])
        .await;
    run.report(&agents).await;
    outputs
        .wait_for(121, "the reports of node B", &mut run.cluster, &[&b])
        .await;
    assert_state_equals_sums(&run, &agents).await;
    run.assert_clean().await;
    // Node B opened the partition again from the store its last run left.
    let log = run.cluster.log(&b);
    let opened = log.lines().any(|l| {
        l.contains(RECOVERED)
            && field(l, "agent_type") == Some(run.versioned.as_str())
            && field(l, "wiped") == Some("false")
    });
    assert!(opened, "node B did not recover the partition:\n{log}");
    assert_store_used(&run.store, &run.state_dir("b"), &run.versioned);
    assert_store_trusted(&run.store, &run.cluster);

    // No record at schema version 1 was written once one at 2 was.
    let versions: Vec<u32> = run
        .journal(0)
        .await
        .iter()
        .map(|(_, env)| env.schema_version)
        .collect();
    let first_v2 = versions.iter().position(|v| *v == 2).unwrap();
    assert!(versions[..first_v2].iter().all(|v| *v == 1));
    assert!(
        versions[first_v2..].iter().all(|v| *v == 2),
        "node A wrote after node B's first record at schema version 2"
    );
    assert!(first_v2 > 0, "no record at schema version 1");
}

/// Waits until a snapshot of the versioned agent's partition 0 has schema
/// version `version`.
async fn wait_for_snapshot_at(run: &Run, version: u32) {
    let deadline = Instant::now() + T;
    loop {
        let snaps = run
            .storage
            .snapshots()
            .load(&run.versioned, 0)
            .await
            .unwrap();
        if snaps
            .snapshots
            .iter()
            .any(|(_, s)| s.schema_version == version)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no snapshot at schema version {version} within {T:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Asserts that `log` holds nothing of the payloads of `journal`: none of
/// the amounts (each of them is a record's, so each is known to be what a
/// payload holds), and no field name of an event or a state.
fn assert_no_payload(log: &str, journal: &[(i64, Envelope)]) {
    let payloads: Vec<String> = journal
        .iter()
        .map(|(_, env)| String::from_utf8_lossy(&env.payload).into_owned())
        .collect();
    for k in 0..100 {
        let amount = amount(k).to_string();
        assert!(
            payloads.iter().any(|p| p.contains(&amount)),
            "the journal holds no record of the amount {amount}: the check proves nothing"
        );
        assert!(
            !log.contains(&amount),
            "node A's log holds the amount {amount}"
        );
    }
    for field in ["\"amount\"", "\"total\"", "\"value\"", "\"source\""] {
        assert!(!log.contains(field), "node A's log holds {field}:\n{log}");
    }
}

/// Number of agents, and so of calls, of the second test.
const CALLS: usize = 20;

/// The Messages API answer to `body`: a message whose text is
/// [`ANSWER`] and the prompt.
fn answer(body: &Value) -> Reply {
    let prompt = body["messages"][0]["content"][0]["text"]
        .as_str()
        .unwrap_or_default();
    Reply::json(
        200,
        &json!({
            "id": "msg_chaos",
            "type": "message",
            "role": "assistant",
            "model": "claude-opus-5-5",
            "content": [{"type": "text", "text": format!("{ANSWER}{prompt}")}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }),
    )
}

#[tokio::test]
async fn mid_task_upgrade_resolves_pending_calls_once() {
    let mut run = Run::new("schema-midtask", 4).await;
    let agents = agents(CALLS);

    // The fake LLM holds every reply until `released`.
    let released = Arc::new(AtomicBool::new(false));
    let llm = ScriptedServer::start().await;
    let gate = Arc::clone(&released);
    llm.respond_with(move |request| {
        let mut reply = answer(&request.body);
        if !gate.load(Ordering::SeqCst) {
            reply.delay = Duration::from_secs(3600);
        }
        reply
    });
    let llm_url = llm.url();
    let env = [("TRUSO_LLM_URL", llm_url.as_str())];

    // Two V1 nodes accept an `Add` and then a question for each of `CALLS`
    // agents, and never get an answer.
    let n1 = run.spawn("n1", 1, &env);
    let n2 = run.spawn("n2", 1, &env);
    for (i, agent) in agents.iter().enumerate() {
        run.add(agent, amount(i)).await;
        run.client
            .send_json(agent, &json!({"Ask": {"text": format!("q{i}")}}))
            .await;
    }
    let deadline = Instant::now() + T;
    while llm.requests().len() < CALLS {
        for node in [&n1, &n2] {
            if let Some(status) = run.cluster.exit_status(node) {
                panic!(
                    "node {} exited ({status}) before its calls started",
                    node.id()
                );
            }
        }
        assert!(
            Instant::now() < deadline,
            "{} of {CALLS} calls started within {T:?}",
            llm.requests().len()
        );
        tokio::time::sleep(POLL).await;
    }
    run.cluster.kill9(n1);
    run.cluster.kill9(n2);
    let records = run.whole_journal().await;
    let intents: Vec<&Envelope> = records
        .iter()
        .filter(|env| env.kind() == Kind::LlmIntent)
        .collect();
    assert_eq!(intents.len(), CALLS, "{intents:?}");
    assert!(
        records.iter().all(|env| env.kind() != Kind::LlmResult),
        "a call was answered before the upgrade"
    );
    assert!(records.iter().all(|env| env.schema_version == 1));
    assert_eq!(
        records
            .iter()
            .filter(|env| env.kind() == Kind::Event)
            .count(),
        CALLS,
        "one V1 event per agent, for its `Add`"
    );

    // Two V2 nodes take over and the replies are released.
    released.store(true, Ordering::SeqCst);
    let v1 = run.spawn("n1", 2, &env);
    let v2 = run.spawn("n2", 2, &env);
    // Counted from the first output: the `Add`s' come first.
    let mut outputs = OutputCount::follow(run.storage.as_ref(), &run.versioned).await;
    outputs
        .wait_for(2 * CALLS, "the answers", &mut run.cluster, &[&v1, &v2])
        .await;
    run.report(&agents).await;
    outputs
        .wait_for(3 * CALLS, "the reports", &mut run.cluster, &[&v1, &v2])
        .await;

    // Each call has one result, and each agent holds its answer.
    let records = run.whole_journal().await;
    let mut results: BTreeMap<String, usize> = BTreeMap::new();
    for env in records.iter().filter(|env| env.kind() == Kind::LlmResult) {
        assert_eq!(
            env.schema_version, 2,
            "a result written after the upgrade is not at schema version 2"
        );
        *results
            .entry(env.call_id.clone().expect("a call id"))
            .or_default() += 1;
    }
    for intent in &intents {
        let call_id = intent.call_id.clone().expect("a call id");
        assert_eq!(
            results.remove(&call_id),
            Some(1),
            "call {call_id} has not exactly one result"
        );
    }
    assert!(results.is_empty(), "results of unknown calls: {results:?}");
    let last = run.last_reports().await;
    for (i, agent) in agents.iter().enumerate() {
        assert_eq!(
            last[agent],
            Reported {
                total: amount(i),
                answers: vec![format!("{ANSWER}q{i}")]
            },
            "{agent}"
        );
    }
    run.assert_clean().await;
    for label in ["n1", "n2"] {
        assert_store_used(&run.store, &run.state_dir(label), &run.versioned);
    }
}
