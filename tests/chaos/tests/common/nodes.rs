//! The running nodes of a chaos test that kills them one after the other,
//! and what their logs say they committed. Shared by `messages.rs` and
//! `waits.rs`, apart from `common` because not every test file uses it; the
//! including file has the modules `assignment`, `common` and `settled`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use truso_core::Envelope;
use truso_testkit::{NodeHandle, ProcessCluster};

use crate::assignment::owned;
use crate::common::{T, field};
use crate::settled::is_settled;

/// Message of the runner's debug line for a unit of work it committed.
pub const COMMITTED: &str = " transaction committed ";
/// How often node logs are read while the group is awaited.
const POLL: Duration = Duration::from_millis(200);

/// A running node and its state directory's label.
pub struct Live {
    /// The node.
    pub handle: NodeHandle,
    /// The label ([`ProcessCluster::state_dir`]).
    pub label: String,
}

/// Panics if a node of `live` has exited: the test stops nodes only itself.
pub fn assert_all_running(cluster: &mut ProcessCluster, live: &[Live], seed: u64) {
    for n in live {
        if let Some(status) = cluster.exit_status(&n.handle) {
            panic!(
                "node {} exited ({status}) although the test did not kill it; seed {seed}:\n{}",
                n.handle.id(),
                cluster.log(&n.handle)
            );
        }
    }
}

/// Waits until every node of `live` owns a partition of agent type `name`
/// and together they own all `partitions` of them.
///
/// # Panics
///
/// If a node exits, or that does not happen within `T`.
pub async fn wait_settled(
    cluster: &mut ProcessCluster,
    live: &[Live],
    name: &str,
    partitions: i32,
    seed: u64,
) {
    let deadline = Instant::now() + T;
    loop {
        assert_all_running(cluster, live, seed);
        let owned: Vec<BTreeSet<i32>> = live
            .iter()
            .map(|n| owned(&cluster.log(&n.handle), name))
            .collect();
        if is_settled(&owned, partitions) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the group did not settle within {T:?}: live nodes own {owned:?}; seed {seed}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Stops the nodes of `live` with SIGTERM and waits until they are gone.
///
/// # Panics
///
/// If one does not stop within `T`, or not cleanly.
pub fn stop_all(cluster: &mut ProcessCluster, live: Vec<Live>, seed: u64) {
    for n in &live {
        cluster.terminate(&n.handle);
    }
    for n in live {
        let id = n.handle.id();
        let status = cluster.wait_exit(n.handle, T);
        assert!(
            status.success(),
            "node {id} did not stop cleanly: {status}; seed {seed}"
        );
    }
}

/// The log of node `id` of `cluster`, running or not.
pub fn log_of(cluster: &ProcessCluster, id: u64) -> String {
    let path = cluster.log_dir().join(format!("node-{id}.log"));
    let bytes = std::fs::read(path).expect("read node log");
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The number in field `key` of a log line.
pub fn number(line: &str, key: &str) -> i64 {
    field(line, key)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no number {key} in {line:?}"))
}

/// The time a log line starts with (`2026-12-22T10:04:05.123456Z`), in Unix
/// milliseconds, rounded down.
pub fn logged_at(line: &str) -> i64 {
    let digits = |from: usize, to: usize| -> i64 {
        line.get(from..to)
            .and_then(|d| d.parse().ok())
            .unwrap_or_else(|| panic!("no timestamp in {line:?}"))
    };
    let (year, month, day) = (digits(0, 4), digits(5, 7), digits(8, 10));
    // Days since 1970-01-01, counting years from March so that a leap day
    // is the last of its year.
    let (y, m) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let days = 365 * y + y / 4 - y / 100 + y / 400 + (153 * m + 2) / 5 + day - 1 - 719_468;
    let seconds = ((days * 24 + digits(11, 13)) * 60 + digits(14, 16)) * 60 + digits(17, 19);
    seconds * 1_000 + digits(20, 23)
}

/// A unit of work a node logged as committed.
struct Commit {
    /// The node.
    node: u64,
    /// When it logged the commit, in Unix milliseconds.
    at: i64,
    /// The offset of the first command it covers.
    first: i64,
    /// The offset of the last.
    last: i64,
}

/// The units of work of one agent type, by partition, as the nodes' logs
/// give them.
#[derive(Default)]
pub struct Commits(BTreeMap<i32, Vec<Commit>>);

impl Commits {
    /// Reads those of agent type `name` from the logs of nodes `ids`.
    pub fn read(cluster: &ProcessCluster, ids: &BTreeSet<u64>, name: &str) -> Commits {
        let mut commits = Commits::default();
        for &node in ids {
            for line in log_of(cluster, node).lines() {
                if !line.contains(COMMITTED) || field(line, "agent_type") != Some(name) {
                    continue;
                }
                let last = number(line, "offset");
                commits
                    .0
                    .entry(number(line, "partition") as i32)
                    .or_default()
                    .push(Commit {
                        node,
                        at: logged_at(line),
                        first: last - number(line, "commands") + 1,
                        last,
                    });
            }
        }
        commits
    }

    /// The node that committed the unit of work which consumed the command
    /// `env` was caused by, and when it logged that, in Unix milliseconds;
    /// `None` if no log shows it: a node was killed between a commit and its
    /// log line, or, on Kafka, the unit's offsets have gaps (the markers of
    /// transactions that wrote commands), which leave its first commands
    /// outside the range its line gives.
    pub fn of(&self, env: &Envelope) -> Option<(u64, i64)> {
        let cause = env.cause.as_ref().expect("a cause");
        self.0
            .get(&cause.partition)?
            .iter()
            .find(|c| (c.first..=c.last).contains(&cause.offset))
            .map(|c| (c.node, c.at))
    }
}

#[test]
fn log_timestamps_are_unix_milliseconds() {
    assert_eq!(logged_at("1970-01-01T00:00:00.000000Z  INFO"), 0);
    assert_eq!(
        logged_at("2024-02-29T12:34:56.789999Z DEBUG"),
        1_709_210_096_789
    );
    assert_eq!(
        logged_at("2026-12-22T00:00:00.001000Z DEBUG"),
        1_797_897_600_001
    );
}
