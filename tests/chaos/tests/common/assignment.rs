//! Which partitions a node owns, read from its log. Shared by the chaos
//! tests that wait for an assignment (`cluster.rs`, `graceful.rs`,
//! `messages.rs`, `waits.rs`), apart from `common` because `graceful.rs` does
//! not use that module: the including file has `field` in its root
//! (`common::field`, or its own).

use std::collections::BTreeSet;

use crate::field;

/// Message of the runner's line for partitions given to a node.
const ASSIGNED: &str = "partitions assigned";
/// Message of the runner's line for partitions taken from a node.
const REVOKED: &str = "partitions revoked";

/// The partitions of `agent_type` that `log` says its node owns now: those
/// assigned and not revoked since (the group uses cooperative assignment, so
/// each line names only the partitions that changed hands).
pub fn owned(log: &str, agent_type: &str) -> BTreeSet<i32> {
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
