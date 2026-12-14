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
mod partitioner;
mod records;
mod traits;

pub use error::StorageError;
pub use partitioner::partition_for;
pub use records::{
    CommandRecord, CommitInfo, ConsumerEvent, DeadReason, DeadRecord, OutputMessage, Owner,
};
pub use traits::{
    BoxFuture, CommandSink, CommandSource, JournalRead, OutputSource, OwnerMap, Owners,
    PartitionWriter, Storage, StorageFactory,
};
