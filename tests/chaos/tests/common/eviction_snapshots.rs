//! What the nodes' logs say of the snapshots written for agents evicted as
//! idle. Shared by `cluster.rs` and `conversation.rs`, apart from
//! `passivation` because `messages.rs` and `waits.rs` cannot use it: their
//! nodes snapshot every agent a unit of work touches, so that no evicted
//! agent has records its snapshot lacks.
//!
//! No log line names an eviction snapshot as one. Here it is one all the
//! same: the nodes run with the library's snapshot policy, and the tests
//! erase nothing and give no agent the 100 records, and no partition the lag
//! of 10,000, that would have it snapshotted for another reason. Runs that
//! evict for the limit only commit no snapshot at all.

use crate::common::field;
use crate::passivation::{counter, evicts_idle};

/// Message of the runner's debug line for a unit of work it committed.
const COMMITTED: &str = " transaction committed ";
/// Message of the line logged when a partition has been opened.
const RECOVERED: &str = " partition recovered ";

/// Asserts, if the run evicts idle agents ([`evicts_idle`]), that the nodes
/// whose `logs` these are committed snapshots of agent type `name`, and that
/// one opened a partition from such snapshots and the journal records they
/// do not cover. Prints the figures.
///
/// # Panics
///
/// If that is not so, with the run's `seed`.
pub fn assert_eviction_snapshots(logs: &[(String, bool)], name: &str, seed: u64) {
    if evicts_idle() {
        check(logs, name, seed);
    }
}

/// See [`assert_eviction_snapshots`].
fn check(logs: &[(String, bool)], name: &str, seed: u64) {
    let (mut committed, mut opened, mut with_tail, mut most) = (0, 0, 0, 0);
    let lines = logs.iter().flat_map(|(log, _)| log.lines());
    for line in lines.filter(|line| field(line, "agent_type") == Some(name)) {
        if line.contains(COMMITTED) {
            committed += counter(line, "snapshots");
        } else if line.contains(RECOVERED) {
            let snapshots = counter(line, "from_snapshots");
            most = most.max(snapshots);
            if snapshots > 0 {
                opened += 1;
                with_tail += u64::from(counter(line, "replayed") > 0);
            }
        }
    }
    let figures = format!(
        "{name}: {committed} eviction snapshots committed, {opened} partitions opened from \
         snapshots (at most {most}), {with_tail} of them with journal records after them; \
         TRUSO_CHAOS_SEED={seed}"
    );
    eprintln!("eviction snapshots: {figures}");
    assert!(
        committed > 0,
        "unproven: no snapshot of an evicted agent was committed: {figures}"
    );
    assert!(
        with_tail > 0,
        "unproven: no partition was opened from eviction snapshots and a tail: {figures}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A log with a commit of `snapshots` snapshots and an open from
    /// `from_snapshots` that replayed `replayed` records, of type `a`, and
    /// lines of another type.
    fn log(snapshots: u64, from_snapshots: u64, replayed: u64) -> Vec<(String, bool)> {
        let lines = |name: &str, [committed, from, tail]: [u64; 3]| {
            format!(
                "2026-12-22T10:04:05.123456Z DEBUG truso_runtime::runner: transaction committed \
                 agent_type=\"{name}\" partition=3 snapshots={committed}\n\
                 2026-12-22T10:04:05.123456Z  INFO truso_runtime::partition: partition recovered \
                 agent_type=\"{name}\" partition=3 replayed={tail} from_snapshots={from} \
                 took_ms=9\n"
            )
        };
        let log = lines("a", [snapshots, from_snapshots, replayed]) + &lines("a-2", [7, 7, 7]);
        vec![(log, true)]
    }

    #[test]
    fn missing_eviction_snapshots_are_reported() {
        check(&log(1, 1, 1), "a", 42);
        for (logs, expected) in [
            (log(0, 1, 1), "no snapshot of an evicted agent"),
            (log(1, 0, 1), "no partition was opened"),
            (log(1, 1, 0), "no partition was opened"),
        ] {
            let panic = std::panic::catch_unwind(|| check(&logs, "a", 42)).expect_err("no panic");
            let message = *panic.downcast::<String>().expect("a formatted message");
            assert!(
                message.contains(expected) && message.contains("TRUSO_CHAOS_SEED=42"),
                "{message}"
            );
        }
    }
}
