//! When a group of nodes has settled, shared by the chaos tests that kill
//! nodes one after the other (`cluster.rs`, `messages.rs`, `waits.rs`).

use std::collections::BTreeSet;

/// Whether the group has settled: every live node owns at least one
/// partition of the agent type and together they own all `partitions` of
/// them. `owned` holds what each live node owns
/// ([`crate::assignment::owned`]).
pub fn is_settled(owned: &[BTreeSet<i32>], partitions: i32) -> bool {
    let all: BTreeSet<i32> = owned.iter().flatten().copied().collect();
    owned.iter().all(|o| !o.is_empty()) && all.len() == partitions as usize
}
