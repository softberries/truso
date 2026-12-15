//! Zombie fencing: a node stopped with SIGSTOP inside an open transaction,
//! longer than its liveness timeout, loses its partitions to another node.
//! When it resumes, it must not land a single record: its commit fails as
//! fenced, it keeps running, and the committed history stays clean. On
//! PostgreSQL the stopped node must also not delay the new owner: its first
//! commit of the held partition comes within the liveness timeout and the
//! takeover bound of the stop. On PostgreSQL the open unit of work is only
//! in the node's memory (nothing reaches the database before the commit
//! statement), so the stopped node holds no lock there: that assertion is
//! about takeover timing. A session stopped inside a statement while it
//! holds the partition's row lock is tested in `truso-postgres`
//! (`a_session_stalled_before_sync_cannot_hold_the_partition_past_the_liveness_timeout`).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use counter::Cmd;
use counter_values::last_values;
use takeover::takeover_bound;
use truso_testkit::{Backend, CommandClient, JournalChecker, NodeHandle, ProcessCluster};

mod common;
mod counter_values;
mod takeover;

const AGENTS: usize = 20;
const PARTITIONS: i32 = 4;
/// Commands sent before the held node resumes: a transaction holds at most
/// 64 commands (the batching default), so these take at least [`HOLD_AT`]
/// transactions.
const FIRST: usize = 64 * HOLD_AT;
/// Commands sent after it resumed.
const SECOND: usize = 40;
/// The held node stops inside its 10th transaction attempt, which the
/// [`FIRST`] commands reach whether batching is on (at most 64 commands per
/// transaction) or off.
const HOLD_AT: usize = 10;
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Transaction timeout of the held node, well above `T`. The broker aborts a
/// transaction open longer than this, which fences its writer as well: with
/// the default 60 s, a run whose takeover did not fence the held writer could
/// still pass once the broker timed the transaction out. With this one, it
/// fails waiting for node B, whose outputs stay invisible behind the open
/// transaction.
const HELD_TXN_TIMEOUT_MS: &str = "600000";
/// Liveness timeout of the nodes: a stopped node keeps its partitions until
/// it expires. 6 s is the Kafka broker's default minimum session timeout.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(6);
/// How long the resumed node may take to report its fenced commit.
const FENCE_WAIT: Duration = Duration::from_secs(30);
/// How often a node's log is read while waiting for a line.
const LOG_POLL: Duration = Duration::from_millis(100);
/// What the fail point prints when it starts holding.
const HOLD_LINE: &str = "failpoint-hold after_send_before_commit";
/// Message of the runner's error line for a fenced writer.
const FENCED: &str = "writer fenced";
/// Message of the runner's debug line for a committed transaction.
const COMMITTED: &str = "transaction committed";
/// Message of the runner's line for a consumer assignment.
const ASSIGNED: &str = "partitions assigned";

/// Waits up to `timeout` until `node`'s log satisfies `found`, and returns the log.
///
/// # Panics
///
/// If it does not within `timeout`.
async fn wait_log(
    cluster: &ProcessCluster,
    node: &NodeHandle,
    timeout: Duration,
    what: &str,
    found: impl Fn(&str) -> bool,
) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let log = cluster.log(node);
        if found(&log) {
            return log;
        }
        assert!(
            Instant::now() < deadline,
            "node {} did not log {what} within {timeout:?}:\n{log}",
            node.id()
        );
        tokio::time::sleep(LOG_POLL).await;
    }
}

/// One line of a runner's log that this test reads.
#[derive(Debug, PartialEq, Eq)]
enum Event {
    /// The fail point started holding.
    Hold,
    /// A transaction of `partition` committed, with `outputs` output records.
    Committed { partition: i32, outputs: usize },
    /// The writer of `partition` was fenced.
    Fenced { partition: i32 },
    /// The consumer was assigned `partitions`.
    Assigned { partitions: Vec<i32> },
}

/// The events of `log` for agent type `agent_type`, in order.
fn events(log: &str, agent_type: &str) -> Vec<Event> {
    let partition = |line: &str| -> i32 {
        field(line, "partition")
            .and_then(|p| p.parse().ok())
            .unwrap_or_else(|| panic!("no partition in {line:?}"))
    };
    log.lines()
        .filter_map(|line| {
            if line.contains(HOLD_LINE) {
                return Some(Event::Hold);
            }
            if field(line, "agent_type") != Some(agent_type) {
                return None;
            }
            if line.contains(FENCED) {
                Some(Event::Fenced {
                    partition: partition(line),
                })
            } else if line.contains(ASSIGNED) {
                let list = field(line, "partitions").expect("assigned partitions");
                let partitions = list
                    .split(',')
                    .filter(|p| !p.trim().is_empty())
                    .map(|p| p.trim().parse().expect("partition number"))
                    .collect();
                Some(Event::Assigned { partitions })
            } else if line.contains(&format!(" {COMMITTED} ")) {
                Some(Event::Committed {
                    partition: partition(line),
                    outputs: field(line, "outputs")
                        .and_then(|n| n.parse().ok())
                        .unwrap_or_else(|| panic!("no outputs in {line:?}")),
                })
            } else {
                None
            }
        })
        .collect()
}

/// The partition of the first fenced line after the hold line, if logged.
fn held_partition(events: &[Event]) -> Option<i32> {
    let hold = events.iter().position(|e| *e == Event::Hold)?;
    events[hold..].iter().find_map(|e| match e {
        Event::Fenced { partition } => Some(*partition),
        _ => None,
    })
}

/// How many transactions committed before the hold line, and how many
/// output records they hold together.
fn committed_before_hold(events: &[Event]) -> (usize, usize) {
    events
        .iter()
        .take_while(|e| **e != Event::Hold)
        .fold((0, 0), |(txns, outs), e| match e {
            Event::Committed { outputs, .. } => (txns + 1, outs + outputs),
            _ => (txns, outs),
        })
}

/// Notes, for each partition of `agent_type` that `log` shows committed and
/// `first` does not hold yet, the time since `since`: an upper bound on when
/// its first commit happened.
fn note_first_commits(
    log: &str,
    agent_type: &str,
    since: Instant,
    first: &mut BTreeMap<i32, Duration>,
) {
    let now = since.elapsed();
    for e in events(log, agent_type) {
        if let Event::Committed { partition, .. } = e {
            first.entry(partition).or_insert(now);
        }
    }
}

/// Sends `count` Adds, the i-th to `agent-<(offset + i) % AGENTS>` with
/// amount `1 + (offset + i) % 7`, and records them in `model`.
async fn send(
    client: &CommandClient,
    model: &mut BTreeMap<String, i64>,
    offset: usize,
    count: usize,
) {
    for i in offset..offset + count {
        let agent = format!("agent-{}", i % AGENTS);
        let amount = 1 + (i % 7) as i64;
        client.send_json(&agent, &Cmd::Add { amount }).await;
        *model.entry(agent).or_default() += amount;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn paused_owner_is_fenced_after_takeover() {
    let started = Instant::now();
    let (storage, [counter, echo]) = setup(["zombie", "zombie-echo"], PARTITIONS).await;
    let partitions = PARTITIONS.to_string();
    let liveness_ms = LIVENESS_TIMEOUT.as_millis().to_string();
    let postgres = fixture().await.backend() == Backend::Postgres;
    let mut cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
    // Each node has a state directory of its own, used only if the store is
    // a disk store. The store is passed explicitly: with a state directory
    // and no store named, a node would use the library default (redb).
    let store = store("memory");
    let state_a = cluster.state_dir("a");
    let state_b = cluster.state_dir("b");
    let state_a = state_a.to_str().expect("UTF-8 state dir");
    let state_b = state_b.to_str().expect("UTF-8 state dir");
    let env = vec![
        ("TRUSO_STORE", store.as_str()),
        ("TRUSO_PARTITIONS", partitions.as_str()),
        // A stopped node holds its partitions until its liveness timeout
        // expires.
        ("TRUSO_LIVENESS_TIMEOUT_MS", liveness_ms.as_str()),
        ("TRUSO_COUNTER_NAME", counter.as_str()),
        ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
    ];
    let mut outputs = OutputCount::follow(storage.as_ref(), &counter).await;
    let release = cluster.log_dir().join("release");
    let release_str = release.to_str().expect("UTF-8 log dir").to_owned();
    let hold_spec = format!("after_send_before_commit:{HOLD_AT}:hold");

    // 1. Node A holds inside its HOLD_AT-th transaction attempt.
    let mut a_env = env.clone();
    a_env.extend([
        ("TRUSO_STATE_DIR", state_a),
        ("TRUSO_FAILPOINT", hold_spec.as_str()),
        ("TRUSO_FAILPOINT_RELEASE", release_str.as_str()),
        ("RUST_LOG", "info,truso_runtime=debug"),
    ]);
    if !postgres {
        a_env.push(("TRUSO_TRANSACTION_TIMEOUT_MS", HELD_TXN_TIMEOUT_MS));
    }
    let a = cluster.spawn(&a_env);
    let client = CommandClient::new(Arc::clone(&storage), &counter);
    let mut model = BTreeMap::new();
    send(&client, &mut model, 0, FIRST).await;

    // 2. Once A holds, stop it. Its commits before the hold become visible.
    let log = wait_log(&cluster, &a, T, HOLD_LINE, |log| log.contains(HOLD_LINE)).await;
    cluster.pause(&a);
    let paused = Instant::now();
    let (committed_before, outputs_before) = committed_before_hold(&events(&log, &counter));
    // The fail point counts transaction attempts, not transactions: an
    // abortable error retried before the hold uses up a hit, so A may have
    // committed fewer than HOLD_AT - 1 transactions. The proof is in the
    // output count and the checker below, not in this number.
    assert!(
        (1..HOLD_AT).contains(&committed_before),
        "{committed_before} committed lines before the hold:\n{log}"
    );
    // The outputs of those transactions, whatever their batch sizes, are
    // visible before B starts.
    outputs
        .wait_for(
            outputs_before,
            "node A before the hold",
            &mut cluster,
            &[&a],
        )
        .await;

    // 3. B takes over once A's liveness expires and commits every command,
    //    the one A holds open included. On PostgreSQL, when B first commits
    //    on each partition is noted (B logs its commits), as seen from here
    //    by reading its log until every command is committed.
    let mut b_env = env.clone();
    b_env.push(("TRUSO_STATE_DIR", state_b));
    if postgres {
        b_env.push(("RUST_LOG", "info,truso_runtime=debug"));
    }
    let b = cluster.spawn(&b_env);
    let mut first_commit = BTreeMap::new();
    if postgres {
        let deadline = Instant::now() + T;
        while outputs.get() < FIRST && Instant::now() < deadline {
            note_first_commits(&cluster.log(&b), &counter, paused, &mut first_commit);
            tokio::time::sleep(LOG_POLL).await;
        }
    }
    outputs.wait_for(FIRST, "node B", &mut cluster, &[&b]).await;
    if postgres {
        note_first_commits(&cluster.log(&b), &counter, paused, &mut first_commit);
    }

    // 4. A resumes: its held commit must fail as fenced.
    std::fs::write(&release, b"").expect("create release file");
    cluster.resume(&a);
    let log = wait_log(&cluster, &a, FENCE_WAIT, "a fenced writer", |log| {
        held_partition(&events(log, &counter)).is_some()
    })
    .await;
    let held = held_partition(&events(&log, &counter)).unwrap();
    if postgres {
        // Review focus 1: A, stopped at the fail point, holds nothing that
        // delays B's open or commits beyond the liveness timeout.
        // Beyond the liveness timeout, node B may take the cluster test's
        // takeover bound (5 s, or TRUSO_TAKEOVER_BOUND_MS) to commit on the
        // partition A held; it also covers B's start here.
        let bound = LIVENESS_TIMEOUT + takeover_bound();
        let took = *first_commit
            .get(&held)
            .unwrap_or_else(|| panic!("node B never committed on partition {held}"));
        assert!(
            took <= bound,
            "node B first committed on held partition {held} {:.2} s after A stopped, \
             over the bound of {bound:?}",
            took.as_secs_f64()
        );
        eprintln!(
            "node B first committed on held partition {held} {:.2} s after A stopped",
            took.as_secs_f64()
        );
    }

    // 5. The cluster still works, A included.
    send(&client, &mut model, FIRST, SECOND).await;
    // A, fenced, keeps running too: step 6 checks it.
    outputs
        .wait_for(FIRST + SECOND, "after the resume", &mut cluster, &[&a, &b])
        .await;

    // 6. A is alive, landed nothing after the takeover, and the history is clean.
    assert!(cluster.is_running(&a), "node A exited after being fenced");
    let outs = all_outputs(storage.as_ref(), &counter, PARTITIONS).await;
    assert_eq!(
        outs.len(),
        FIRST + SECOND,
        "an output is missing or was committed twice"
    );
    assert_eq!(
        last_values(&outs),
        model,
        "a final value differs from the model"
    );
    JournalChecker::check(storage.as_ref(), &counter, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();

    let log = cluster.log(&a);
    let events = events(&log, &counter);
    let hold = events.iter().position(|e| *e == Event::Hold).unwrap();
    // Between the hold and the fence, A commits nothing: the runner is
    // sequential, so the held transaction's outcome is its next event.
    let fence = hold
        + events[hold..]
            .iter()
            .position(|e| matches!(e, Event::Fenced { .. }))
            .unwrap();
    assert!(
        !events[hold..fence]
            .iter()
            .any(|e| matches!(e, Event::Committed { .. })),
        "node A committed between the hold and the fence:\n{log}"
    );
    // After the fence, A commits on the held partition only once the
    // partition was assigned to it again: a new writer, which fences B.
    for e in &events[fence..] {
        match e {
            Event::Assigned { partitions } if partitions.contains(&held) => break,
            Event::Committed { partition, .. } => assert_ne!(
                *partition, held,
                "node A committed on fenced partition {held} before it was assigned again:\n{log}"
            ),
            _ => {}
        }
    }
    assert_store_used(&store, state_a, &counter);
    assert_store_used(&store, state_b, &counter);
    assert_store_trusted(&store, &cluster);
    eprintln!(
        "paused_owner_is_fenced_after_takeover: held partition {held}, {:.1} s",
        started.elapsed().as_secs_f64()
    );
}
