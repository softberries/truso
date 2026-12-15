//! Graceful stop: a node process stopped with SIGINT (Ctrl-C) or SIGTERM
//! (a supervisor's or container runtime's stop) leaves before it exits, so that the node still running takes all of its partitions
//! without waiting for the liveness timeout. On PostgreSQL the stopped
//! node's member rows are gone by the time its process has exited.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use tokio::sync::OnceCell;
use truso_testkit::{NodeHandle, ProcessCluster, StorageFixture};

/// Partitions of both agent types.
const PARTITIONS: i32 = 4;
/// Liveness timeout of the nodes (Kafka: group session timeout): long, so
/// that a takeover that waited for it cannot pass for a prompt one.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(30);
/// How soon after the stopped node exits the other must hold every
/// partition: a third of the liveness timeout.
const TAKEOVER_BOUND: Duration = Duration::from_secs(10);
/// Upper bound on the waits for the nodes to start and share the partitions.
const WAIT: Duration = Duration::from_secs(120);
/// How long the interrupted node may take to exit.
const EXIT_WAIT: Duration = Duration::from_secs(60);
/// How often node logs are read while waiting.
const POLL: Duration = Duration::from_millis(100);
/// The node binary.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Message of the runner's line for partitions given to a node.
const ASSIGNED: &str = "partitions assigned";
/// Message of the runner's line for partitions taken from a node.
const REVOKED: &str = "partitions revoked";
/// Member rows of one agent type, in the schema the nodes use (`truso`).
const MEMBERS: &str = "SELECT count(*) FROM truso.members WHERE agent_type = :'agent_type'";

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

/// The storage fixture, chosen by `TRUSO_TEST_STORAGE`. (This file does not
/// use the shared `common` module: most of it would be unused here.)
async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Value of field `key` in a log line of the fmt subscriber (`key=value`,
/// quotes removed), if present. As `common::field`.
fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let start = line.find(&format!(" {key}="))? + key.len() + 2;
    let rest = &line[start..];
    let value = if let Some(list) = rest.strip_prefix('[') {
        &list[..list.find(']')?]
    } else {
        rest.split(' ').next()?
    };
    Some(value.trim_matches('"'))
}

/// The partitions of `agent_type` that `log` says its node holds now.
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

/// Waits up to `timeout` until `done` holds for what each of `nodes` owns
/// of `agent_type`, and returns how long that took.
async fn wait_owned(
    cluster: &ProcessCluster,
    nodes: &[&NodeHandle],
    agent_type: &str,
    timeout: Duration,
    what: &str,
    done: impl Fn(&[BTreeSet<i32>]) -> bool,
) -> Duration {
    let start = Instant::now();
    loop {
        let held: Vec<BTreeSet<i32>> = nodes
            .iter()
            .map(|n| owned(&cluster.log(n), agent_type))
            .collect();
        if done(&held) {
            return start.elapsed();
        }
        assert!(
            start.elapsed() < timeout,
            "{what} not within {timeout:?}: {agent_type} held {held:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// How a node is asked to stop.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// SIGINT, as Ctrl-C sends.
    Interrupt,
    /// SIGTERM, as a supervisor or container runtime sends.
    Terminate,
}

impl Stop {
    /// Sends the signal to `node`.
    fn send(self, cluster: &ProcessCluster, node: &NodeHandle) {
        match self {
            Stop::Interrupt => cluster.interrupt(node),
            Stop::Terminate => cluster.terminate(node),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gracefully_stopped_node_leaves_and_hands_over_at_once() {
    stopped_node_leaves_and_hands_over_at_once(Stop::Interrupt).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn node_stopped_by_sigterm_leaves_and_hands_over_at_once() {
    stopped_node_leaves_and_hands_over_at_once(Stop::Terminate).await;
}

/// Two nodes share the partitions; node A is stopped with `stop` and must
/// exit with success, gone from the membership by then (PostgreSQL: no
/// member row of its left), and node B must hold every partition within
/// [`TAKEOVER_BOUND`] of A's exit. B is then stopped the same way.
async fn stopped_node_leaves_and_hands_over_at_once(stop: Stop) {
    let f = fixture().await;
    let storage = f.storage();
    let [counter, echo] = ["graceful-counter", "graceful-echo"].map(|p| f.unique_name(p));
    for name in [&counter, &echo] {
        storage.ensure(name, PARTITIONS).await.unwrap();
    }
    let all: BTreeSet<i32> = (0..PARTITIONS).collect();
    let liveness_ms = LIVENESS_TIMEOUT.as_millis().to_string();
    let parts = PARTITIONS.to_string();
    let env = [
        ("TRUSO_PARTITIONS", parts.as_str()),
        ("TRUSO_COUNTER_NAME", counter.as_str()),
        ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
        ("TRUSO_LIVENESS_TIMEOUT_MS", liveness_ms.as_str()),
        ("TRUSO_STORE", "memory"),
    ];
    let mut cluster = ProcessCluster::new(Path::new(NODE), f);

    let a = cluster.spawn(&env);
    wait_owned(&cluster, &[&a], &counter, WAIT, "node A holds all", |h| {
        h[0] == all
    })
    .await;
    let b = cluster.spawn(&env);
    for name in [&counter, &echo] {
        wait_owned(&cluster, &[&a, &b], name, WAIT, "nodes share", |h| {
            !h[0].is_empty()
                && !h[1].is_empty()
                && h[0].is_disjoint(&h[1])
                && h[0].union(&h[1]).count() == all.len()
        })
        .await;
    }

    stop.send(&cluster, &a);
    let status = cluster.wait_exit(a, EXIT_WAIT);
    assert!(
        status.success(),
        "{stop:?}: node A did not stop cleanly: {status}"
    );
    if let Some(pg) = f.postgres() {
        for name in [&counter, &echo] {
            let rows = pg.psql(MEMBERS, &[("agent_type", name)]);
            assert_eq!(
                rows, "1",
                "{name}: member rows once node A exited (B's only)"
            );
        }
    }
    for name in [&counter, &echo] {
        let took = wait_owned(
            &cluster,
            &[&b],
            name,
            LIVENESS_TIMEOUT,
            "B holds all",
            |h| h[0] == all,
        )
        .await;
        assert!(
            took <= TAKEOVER_BOUND,
            "{name}: node B held every partition {took:?} after A exited, over {TAKEOVER_BOUND:?}"
        );
    }

    stop.send(&cluster, &b);
    let status = cluster.wait_exit(b, EXIT_WAIT);
    assert!(
        status.success(),
        "{stop:?}: node B did not stop cleanly: {status}"
    );
}
