//! Readers of an agent type's committed history, shared by the chaos tests
//! that fold journals (`conversation.rs`, `messages.rs`, `waits.rs`),
//! apart from `common` because not every test file uses them.

use std::collections::BTreeMap;

use truso_core::Envelope;
use truso_storage::{PartitionSnapshots, Storage};
use truso_testkit::JournalChecker;

use crate::common::T;

/// The committed journal of partition `p` of `name`, with offsets.
pub async fn partition_journal(storage: &dyn Storage, name: &str, p: i32) -> Vec<(i64, Envelope)> {
    tokio::time::timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("the journal read did not reach the end")
        .unwrap()
}

/// Every agent's journal records of `name`, in seq order.
pub async fn journals(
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
pub async fn snapshots(storage: &dyn Storage, name: &str, p: i32) -> PartitionSnapshots {
    tokio::time::timeout(T, storage.snapshots().load(name, p))
        .await
        .expect("the snapshot load did not end")
        .unwrap()
}

/// Asserts that the journal checker finds the history of `name` clean.
pub async fn assert_clean(storage: &dyn Storage, name: &str, partitions: i32) {
    let check = JournalChecker::check(storage, name, partitions);
    tokio::time::timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap()
        .assert_clean();
}
