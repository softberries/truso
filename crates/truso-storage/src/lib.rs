//! Storage for Truso: the traits a storage backend implements, and the
//! record types every backend shares.
//!
//! The runtime reaches storage only through [`Storage`] and the traits it
//! hands out. The contracts are stated on the traits; a backend states how it
//! meets them in its own crate.

#[cfg(feature = "conformance")]
pub mod conformance;
mod error;
pub mod headers;
mod names;
mod page;
mod partitioner;
mod records;
mod snapshot;
mod traits;

pub use error::StorageError;
pub use names::{check_agent_id, check_agent_type, check_header_names};

/// The name of agent type `agent_type`'s commands store,
/// `truso.<agent_type>.commands`, on every backend.
///
/// The journal records it as the [`truso_core::Cause`] topic of each step,
/// and a dead letter names it in its [`headers::DEAD_SOURCE`] header, so
/// journals and dead letters read the same whatever the backend. It is the
/// Kafka backend's commands topic.
pub fn commands_store(agent_type: &str) -> String {
    format!("truso.{agent_type}.commands")
}
pub use page::{
    Page, bad_cursor, check_page_bound, cursor_position, dead_cursor, parse_dead_cursor,
};
pub use partitioner::partition_for;
pub use records::{
    CommandRecord, CommitInfo, ConsumerEvent, DeadReason, DeadRecord, NewCommand, OutputMessage,
    Owner,
};
pub use snapshot::{SNAPSHOT_FORMAT, SnapshotBlob, SnapshotHead, SnapshotRecord, SnapshotSeal};
pub use traits::{
    AgentKeys, BoxFuture, CommandSink, CommandSource, FollowFrom, JournalChunk, JournalFollow,
    JournalRead, KeyRead, OutputFollow, OutputSource, OwnerMap, Owners, PartitionSnapshots,
    PartitionWriter, SnapshotRead, SnapshotScan, Storage, StorageFactory,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_store_is_truso_dot_type_dot_commands() {
        assert_eq!(commands_store("x"), "truso.x.commands");
        assert_eq!(
            commands_store("dispute-agent"),
            "truso.dispute-agent.commands"
        );
    }
}
