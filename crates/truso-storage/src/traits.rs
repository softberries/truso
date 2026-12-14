//! The storage traits a backend implements.
//!
//! Terms used in the contracts below:
//!
//! - An agent type's storage has a fixed number of *partitions*. An agent's
//!   commands, journal, outputs and dead letters are placed by
//!   [`crate::partition_for`] of its id. A command may be sent to another
//!   partition ([`CommandSink::send_to_partition`], [`CommandSink::send_raw`]);
//!   it is then dead-lettered as [`crate::DeadReason::Misplaced`] in the
//!   partition it was read from.
//! - An *offset* is an `i64` position in a partition. Offsets increase in
//!   commit order; they need not be dense.
//! - A record is *committed* once the [`PartitionWriter::commit`] that wrote
//!   it has returned `Ok`. Readers never see a record that is not committed,
//!   nor one whose unit of work was aborted or fenced.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use truso_core::{Envelope, OutputRecord};

use crate::{
    CommandRecord, CommitInfo, ConsumerEvent, DeadRecord, OutputMessage, Owner, StorageError,
};

/// A boxed future that can move between threads.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The owner of each (agent type, partition), as [`OwnerMap::load`] returns it.
pub type Owners = HashMap<(String, i32), Owner>;

/// One storage backend, shared by every agent type of a node.
pub trait Storage: Send + Sync + 'static {
    /// Creates what the agent type needs, with `partitions` partitions, or
    /// checks that what exists matches. Idempotent: safe to call from every
    /// node, concurrently.
    ///
    /// Fails with [`StorageError::LayoutMismatch`] if what exists differs from
    /// what would be created (for example in its partition count), and with
    /// [`StorageError::Config`] if `partitions` is not positive.
    fn ensure<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// The partition count of an agent type [`Storage::ensure`] has set up.
    /// Fails with [`StorageError::Config`] if it has not been set up.
    fn partition_count<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<i32, StorageError>>;

    /// Joins the nodes that process the agent type's commands.
    ///
    /// The partitions are shared out among the joined nodes, and shared out
    /// again as nodes join and leave; the returned source reports each change
    /// as [`ConsumerEvent::Assigned`] and [`ConsumerEvent::Revoked`]. An
    /// assignment is not exclusive by itself: a node that lost a partition
    /// may still hold a writer for it, and only
    /// [`CommandSource::open_partition`] by the new owner fences that writer.
    ///
    /// Delivery of each assigned partition resumes at its committed command
    /// position (the `next_offset` of its last [`PartitionWriter::commit`]),
    /// or at its first command if nothing is committed. Commands past that
    /// position are delivered again after a reassignment or restart, so
    /// delivery is at least once; a commit makes the effect of a command
    /// exactly once.
    fn commands<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>>;

    /// A sender of the agent type's commands.
    fn command_sink(&self, agent_type: &str) -> Result<Arc<dyn CommandSink>, StorageError>;

    /// A reader of committed records, of any agent type.
    fn reader(&self) -> Arc<dyn JournalRead>;

    /// The map of partition owners, of every agent type.
    fn owners(&self) -> Arc<dyn OwnerMap>;

    /// Follows the agent type's committed outputs, of every partition, from
    /// the first. Joins nothing and records no position: every source
    /// returned starts from the first output again.
    ///
    /// Fails with [`StorageError::Config`] if the agent type has not been set up.
    fn outputs<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>>;

    /// Largest record, key, payload and headers together, that can be
    /// stored. An append of a larger record fails with
    /// [`StorageError::RecordTooLarge`], at the append or at the commit.
    ///
    /// The conformance suite tests this limit only up to 64 MiB: above it,
    /// its over-limit case is skipped rather than allocate such a record.
    fn max_record_bytes(&self) -> usize;
}

/// One node's membership among the nodes processing an agent type's
/// commands, and the commands of the partitions assigned to it.
///
/// The membership ends when the source and every writer opened from it
/// ([`CommandSource::open_partition`]) have been dropped: a writer may keep
/// it alive. Callers drop a source's writers first, or together with it;
/// until the membership ends, the partitions are not shared out again
/// without it.
pub trait CommandSource: Send + Sync {
    /// The next event. Cancel safe. A queued assignment change is yielded before any command.
    ///
    /// Commands of one partition are yielded in offset order, committed
    /// commands only. A record that cannot be decoded as a command is yielded
    /// as [`ConsumerEvent::Dead`], in its place in that order. Must be called
    /// regularly: a node that stops calling it may be taken for gone and lose
    /// its partitions.
    fn next(&self) -> BoxFuture<'_, Result<ConsumerEvent, StorageError>>;

    /// An assignment change already queued, without waiting.
    ///
    /// `None` if there is none, or if [`CommandSource::next`] is running.
    /// Commands are not touched, so their order is unchanged.
    fn try_rebalance(&self) -> Option<ConsumerEvent>;

    /// Opens a partition for writing and fences every writer opened for it before.
    ///
    /// Fencing holds across nodes and processes: once this returns, a writer
    /// opened earlier for the partition fails its next
    /// [`PartitionWriter::commit`] with [`StorageError::Fenced`], and nothing
    /// it appended becomes visible. A unit of work such a writer left open is
    /// aborted, so a read of the partition after this returns
    /// ([`JournalRead::read_partition`], [`JournalRead::offsets`]) sees every
    /// committed record and nothing that can still commit.
    fn open_partition(
        &self,
        partition: i32,
    ) -> BoxFuture<'_, Result<Box<dyn PartitionWriter>, StorageError>>;
}

/// The only writer of one partition of an agent type, until a newer one is
/// opened for it.
///
/// Records are appended to a unit of work, opened by
/// [`PartitionWriter::begin`] and ended by [`PartitionWriter::commit`] or
/// [`PartitionWriter::abort`]. Nothing appended is visible before the commit.
pub trait PartitionWriter: Send + Sync {
    /// Opens a unit of work.
    fn begin(&self) -> Result<(), StorageError>;

    /// Appends a journal record of agent `env.agent_id` to the open unit of
    /// work, on this writer's partition. Within a partition, journal records
    /// become visible in append order.
    ///
    /// Fails with [`StorageError::RecordTooLarge`] if the record is over the
    /// limit; the unit of work must then be aborted.
    fn append_journal(&self, env: &Envelope) -> Result<(), StorageError>;

    /// Appends an output record of `agent_id` to the open unit of work, on
    /// this writer's partition, carrying `out.seq` and `out.codec`.
    ///
    /// Fails with [`StorageError::RecordTooLarge`] if the record is over the
    /// limit; the unit of work must then be aborted.
    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), StorageError>;

    /// Appends a dead-lettered commands record to the open unit of work, with
    /// its key, payload and headers as received, its reason, its source
    /// position and, if truncated, its original payload length. Read back
    /// with [`JournalRead::read_dead`].
    ///
    /// Fails with [`StorageError::Config`] if the record is not from this
    /// writer's partition, and with [`StorageError::RecordTooLarge`] if it is
    /// over the limit; the unit of work must then be aborted.
    fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError>;

    /// Makes everything appended since `begin` visible, together with the fact that
    /// this partition's commands below `next_offset` are consumed. All or nothing.
    ///
    /// Returns the offset of each journal record of the unit of work, in
    /// append order. Fails with [`StorageError::Fenced`] if a newer writer of
    /// the partition was opened: then none of the records becomes visible,
    /// and every later call of this writer fails with
    /// [`StorageError::Fenced`] too. Fails with
    /// [`StorageError::RecordTooLarge`] or [`StorageError::Abortable`] if the
    /// unit of work cannot commit and must be aborted; the writer stays
    /// usable. With any other error, whether the unit of work committed is
    /// not known.
    fn commit(&self, next_offset: i64) -> BoxFuture<'_, Result<CommitInfo, StorageError>>;

    /// Aborts the open unit of work: none of its records becomes visible, and
    /// the committed command position is unchanged.
    fn abort(&self) -> BoxFuture<'_, Result<(), StorageError>>;
}

/// Sends commands to an agent type's partitions. Each send is durable and
/// readable by [`CommandSource::next`] once it returns `Ok`. A send retried
/// after an error may store the command twice: delivery is at least once,
/// and receivers tell duplicates apart by a command id header.
pub trait CommandSink: Send + Sync {
    /// Sends a command keyed by `agent_id` with the given headers (for example
    /// [`crate::headers::KIND`], [`crate::headers::CODEC`],
    /// [`crate::headers::CALL_ID`], [`crate::headers::COMMAND_ID`]) to the
    /// partition [`crate::partition_for`] of the key, and returns that
    /// partition and the command's offset. Commands sent one after another
    /// to the same partition keep their order.
    fn send<'a>(
        &'a self,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>>;

    /// Like [`CommandSink::send`], but to `partition` whatever the key maps
    /// to. For records that must land where an agent's journal already is,
    /// such as an LLM result sent to the partition of its intent.
    fn send_to_partition<'a>(
        &'a self,
        partition: i32,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>>;

    /// Sends a record exactly as given, to `partition`: no key if `key` is
    /// `None`, and header values as raw bytes. For tools and tests that need
    /// records the runtime cannot decode as commands, such as a record with
    /// no key or with a key that is not UTF-8.
    fn send_raw<'a>(
        &'a self,
        partition: i32,
        key: Option<&'a [u8]>,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a [u8])],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>>;
}

/// Reads an agent type's records up to their current end, then stops. Every
/// read returns committed records only, each partition in offset order.
pub trait JournalRead: Send + Sync {
    /// Reads the journal records of one partition from `from_offset` to the end.
    ///
    /// Open the partition's writer first ([`CommandSource::open_partition`]),
    /// so that no unit of work of an earlier writer can still commit below
    /// the end. Fails if `from_offset` is below the first offset still
    /// stored: a replay never silently skips history.
    fn read_partition<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
    ) -> BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>>;

    /// The (start, end) offsets of one journal partition: the first offset
    /// still stored, and an offset above every record written so far, at
    /// which [`JournalRead::read_partition`] stops once the partition's
    /// writer is open.
    fn offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<(i64, i64), StorageError>>;

    /// Every record of one commands partition, from the first. A record
    /// [`CommandSource::next`] would yield as [`ConsumerEvent::Dead`] is an
    /// `Err` with its reason.
    fn read_commands<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>>;

    /// Every dead-lettered record of the agent type, partition by partition.
    ///
    /// `partition` and `offset` of each are its position in the commands,
    /// and its headers include [`crate::headers::DEAD_REASON`] and
    /// [`crate::headers::DEAD_SOURCE`]. Fails with [`StorageError::Config`]
    /// if the agent type has not been set up.
    fn read_dead<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>>;

    /// Every output record of one partition, from the first.
    fn read_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<OutputMessage>, StorageError>>;

    /// The committed command position (the `next_offset` of the last
    /// [`PartitionWriter::commit`]) of commands partitions `0..partitions`,
    /// indexed by partition; `None` where nothing is committed. A position
    /// of a unit of work still open is not returned. Reads only: does not
    /// join the nodes processing the commands.
    fn committed_offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>>;
}

/// Which node owns each partition of each agent type.
///
/// Entries are hints: a node publishes after it opens a partition, nothing
/// is published when it loses one, and the next owner replaces the entry. An
/// entry can therefore name a gone node until its partition is taken over.
pub trait OwnerMap: Send + Sync {
    /// Records `owner` as the owner of `partition` of `agent_type`, replacing
    /// the previous entry. Durable once it returns `Ok`.
    fn publish<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        owner: &'a Owner,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// The last owner published for each (agent type, partition); empty if
    /// nothing was ever published.
    fn load(&self) -> BoxFuture<'_, Result<Owners, StorageError>>;
}

/// Follows an agent type's committed outputs.
pub trait OutputSource: Send {
    /// Waits for the next committed output. Outputs of one partition come in
    /// offset order; outputs of different partitions in no fixed order.
    fn next(&mut self) -> BoxFuture<'_, Result<OutputMessage, StorageError>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traits_are_dyn_compatible() {
        let storage: Option<Arc<dyn Storage>> = None;
        let source: Option<Box<dyn CommandSource>> = None;
        let writer: Option<Box<dyn PartitionWriter>> = None;
        assert!(storage.is_none() && source.is_none() && writer.is_none());
    }
}
