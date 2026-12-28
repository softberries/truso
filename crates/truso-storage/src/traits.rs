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
//! - An *offset* is an `i64` position in a partition. Commands, journal,
//!   outputs and dead letters each have an offset space of their own in each
//!   partition. Within one, offsets are unique and increase in commit order
//!   (for commands, in the order sends are stored); they need not be dense.
//! - A record is *committed* once the [`PartitionWriter::commit`] that wrote
//!   it has returned `Ok`. Readers never see a record that is not committed,
//!   nor one whose unit of work was aborted or fenced. A committed record is
//!   visible to every reader, of any storage instance, no later than its
//!   commit returns; it may be visible slightly earlier. Kafka does not
//!   fully meet this: its transaction markers are written after the commit
//!   is acknowledged, so a reader can miss a record for a moment after
//!   `commit` returned (see `truso-kafka`'s storage module). This is an
//!   accepted Kafka exception, not a bug: Kafka's `commit` does not wait
//!   for the markers.
//! - Commands are retained: consuming them (a commit past them) does not
//!   remove them, and [`JournalRead::read_commands`] returns every command
//!   ever sent to the partition. On Kafka, only those still within the
//!   commands topic's retention (the broker's, 7 days by default).
//! - *U+0000 (NUL)* is refused in names on every backend, because
//!   PostgreSQL's `text` cannot hold it. An agent type name holding it is
//!   refused by every [`Storage`] method that takes one and returns a
//!   `Result` ([`crate::check_agent_type`]); an agent id holding it by
//!   [`CommandSink::send`] and [`CommandSink::send_to_partition`]
//!   ([`crate::check_agent_id`]); a header name holding it by every send,
//!   [`CommandSink::send_raw`] included ([`crate::check_header_names`]);
//!   and any of the three by [`PartitionWriter::append_command`].
//!   Each refusal is [`StorageError::Config`], made before anything is
//!   stored or any connection is used. Keys of [`CommandSink::send_raw`]
//!   are bytes and are not checked.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use truso_core::{Envelope, OutputRecord};
use truso_crypt::AgentKey;

use crate::{
    CommandRecord, CommitInfo, ConsumerEvent, DeadRecord, NewCommand, OutputMessage, Owner, Page,
    SnapshotHead, SnapshotRecord, StorageError,
};

/// A boxed future that can move between threads.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Makes storage instances of one backend on one database (one cluster).
///
/// Each call yields an independent instance, as a separate process would
/// create: it shares no clients, connections, caches or in-memory state with
/// the instances returned before, only what the backend stores.
pub type StorageFactory = Arc<dyn Fn() -> BoxFuture<'static, Arc<dyn Storage>> + Send + Sync>;

/// The owner of each (agent type, partition), as [`OwnerMap::load`] returns it.
pub type Owners = HashMap<(String, i32), Owner>;

/// The key of each agent of one partition, by agent id, as [`KeyRead::load`]
/// returns it.
pub type AgentKeys = HashMap<String, AgentKey>;

/// One storage backend, shared by every agent type of a node.
pub trait Storage: Send + Sync + 'static {
    /// Creates what the agent type needs, with `partitions` partitions, or
    /// checks that what exists matches. Idempotent: safe to call from every
    /// node, concurrently.
    ///
    /// Fails with [`StorageError::LayoutMismatch`] if what exists differs from
    /// what would be created (for example in its partition count), and with
    /// [`StorageError::Config`] if `partitions` is not positive or if
    /// `agent_type` holds U+0000 ([`crate::check_agent_type`], checked
    /// before anything is created).
    fn ensure<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// The partition count of an agent type [`Storage::ensure`] has set up.
    /// Fails with [`StorageError::Config`] if it has not been set up, or if
    /// `agent_type` holds U+0000 ([`crate::check_agent_type`]).
    fn partition_count<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<i32, StorageError>>;

    /// The partition count of an agent type, or `None` if
    /// [`Storage::ensure`] has not set it up: as
    /// [`Storage::partition_count`], for a caller to whom a missing agent
    /// type is an answer, not a failure. Every error means the count could
    /// not be read. Creates nothing.
    ///
    /// Fails with [`StorageError::Config`] if `agent_type` holds U+0000
    /// ([`crate::check_agent_type`]).
    fn find_partitions<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Option<i32>, StorageError>>;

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
    /// exactly once. [`CommandSource`] states when the position is read.
    ///
    /// Fails with [`StorageError::Config`] if `agent_type` holds U+0000
    /// ([`crate::check_agent_type`]), before joining.
    fn commands<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>>;

    /// A sender of the agent type's commands. Fails with
    /// [`StorageError::Config`] if `agent_type` holds U+0000
    /// ([`crate::check_agent_type`]).
    fn command_sink(&self, agent_type: &str) -> Result<Arc<dyn CommandSink>, StorageError>;

    /// A reader of committed records, of any agent type.
    fn reader(&self) -> Arc<dyn JournalRead>;

    /// The map of partition owners, of every agent type.
    fn owners(&self) -> Arc<dyn OwnerMap>;

    /// Follows the agent type's committed outputs, of every partition, from
    /// the first. Joins nothing and records no position: every source
    /// returned starts from the first output again.
    ///
    /// Fails with [`StorageError::Config`] if the agent type has not been
    /// set up, or if `agent_type` holds U+0000 ([`crate::check_agent_type`]).
    fn outputs<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>>;

    /// Follows the committed journal records of one partition, starting where
    /// `from` says; [`JournalFollow`] states what is yielded. Joins no group,
    /// opens no writer, fences nobody and records no position.
    ///
    /// Where [`FollowFrom::End`] is, is settled before this returns: a record
    /// committed after that is yielded, also one appended before.
    ///
    /// Fails with [`StorageError::Config`] if the agent type has not been set
    /// up or has no such partition, or if `agent_type` holds U+0000
    /// ([`crate::check_agent_type`]).
    fn follow_journal<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn JournalFollow>, StorageError>>;

    /// As [`Storage::follow_journal`], for the committed outputs of one
    /// partition.
    fn follow_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn OutputFollow>, StorageError>>;

    /// Largest record, key, payload and headers together, that can be
    /// stored. An append of a larger record fails with
    /// [`StorageError::RecordTooLarge`], at the append or at the commit; a
    /// send of one fails with it too ([`CommandSink`]). A record of this
    /// size less 4,096 bytes is accepted by a send and by
    /// [`PartitionWriter::append_journal`] plus [`PartitionWriter::commit`].
    ///
    /// The conformance suite tests this limit only up to 64 MiB: above it,
    /// its over-limit case is skipped rather than allocate such a record.
    fn max_record_bytes(&self) -> usize;

    /// A reader of the committed agent keys, of any agent type.
    fn keys(&self) -> Arc<dyn KeyRead>;

    /// A reader of the committed snapshots and watermarks, of any agent type.
    fn snapshots(&self) -> Arc<dyn SnapshotRead>;
}

/// One node's membership among the nodes processing an agent type's
/// commands, and the commands of the partitions assigned to it.
///
/// The membership ends when the source and every writer opened from it
/// ([`CommandSource::open_partition`]) have been dropped: a writer may keep
/// it alive. Callers drop a source's writers first, or together with it;
/// until the membership ends, the partitions are not shared out again
/// without it.
///
/// After [`ConsumerEvent::Assigned`] names a partition, the caller calls
/// [`CommandSource::open_partition`] for it before calling
/// [`CommandSource::next`] again. Commands of the partition yielded after
/// that open returned start at its committed position as of the fence: no
/// command consumed by a commit of an earlier writer is yielded, also when
/// that writer committed after the assignment.
///
/// Liveness: a source stays a member while [`CommandSource::next`] is called
/// at least every 60 s. A backend may judge liveness by a heartbeat of its
/// own, and must drop a member whose `next` has not been called for a bound
/// the backend states, so that its partitions are shared out again.
pub trait CommandSource: Send + Sync {
    /// The next event. Cancel safe. A queued assignment change is yielded before any command.
    ///
    /// Commands of one partition are yielded in offset order, committed
    /// commands only. A record that cannot be decoded as a command is yielded
    /// as [`ConsumerEvent::Dead`], in its place in that order. Must be called
    /// regularly (see the liveness rule above): a node that stops calling it
    /// is taken for gone and loses its partitions.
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
    ///
    /// May fail with [`StorageError::Fenced`] when it loses a race with a
    /// newer open of the same partition.
    fn open_partition(
        &self,
        partition: i32,
    ) -> BoxFuture<'_, Result<Box<dyn PartitionWriter>, StorageError>>;

    /// Leaves the membership and returns once it has left, so that the
    /// partitions are shared out among the other nodes without waiting for
    /// the liveness bound. For a graceful stop: drop every writer opened
    /// from this source first, and call nothing on the source afterwards
    /// but `drop`. Does not fail: a backend that cannot leave reports it
    /// itself, and the node is then dropped by the liveness rule.
    ///
    /// The default does nothing; the membership then ends when the source
    /// and its writers are dropped, as above, without waiting. Kafka keeps
    /// the default (its consumer leaves the group when it is dropped).
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// The only writer of one partition of an agent type, until a newer one is
/// opened for it.
///
/// Records are appended to a unit of work, opened by
/// [`PartitionWriter::begin`] and ended by [`PartitionWriter::commit`] or
/// [`PartitionWriter::abort`]. Nothing appended is visible before the commit.
///
/// `begin` and the `append_*` methods do not block on I/O: a backend may
/// buffer what is appended and write all of it in `commit`.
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

    /// Appends a command to `partition` of agent type `agent_type`, this
    /// writer's own or another, to the open unit of work. Unlike the other
    /// appends it is not bound to this writer's partition.
    ///
    /// The command is visible to that type's [`CommandSource`]s and to
    /// [`JournalRead::read_commands`] once the unit of work commits, stored
    /// and delivered as one sent by a [`CommandSink`]; gone if the unit is
    /// aborted or the writer is fenced. The commands one unit of work
    /// appends to one partition become visible in append order.
    ///
    /// Fails with [`StorageError::RecordTooLarge`] if the record (agent id,
    /// payload and headers together) is over the limit; the unit of work
    /// must then be aborted. Fails with [`StorageError::Config`], appending
    /// nothing and leaving the unit of work as it was, if `agent_type`
    /// ([`crate::check_agent_type`]), the agent id
    /// ([`crate::check_agent_id`]) or a header name
    /// ([`crate::check_header_names`]) holds U+0000.
    ///
    /// Does not check that the agent type is set up or has the partition:
    /// the caller resolves both first ([`Storage::find_partitions`],
    /// [`crate::partition_for`]). If it has not, what the commit does is the
    /// backend's own, and stated by it; the command never reaches another
    /// agent type or partition.
    fn append_command(
        &self,
        agent_type: &str,
        partition: i32,
        cmd: &NewCommand,
    ) -> Result<(), StorageError>;

    /// Stores `key` as the key of agent `agent_id` on this writer's
    /// partition, in the open unit of work, replacing the agent's key if it
    /// has one. Visible to [`KeyRead::load`] once the unit of work commits;
    /// gone if it is aborted or the writer is fenced.
    fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError>;

    /// Deletes the key of agent `agent_id` on this writer's partition, in
    /// the open unit of work, as [`PartitionWriter::put_key`] stores one.
    /// Deleting a key that does not exist is not an error.
    fn delete_key(&self, agent_id: &str) -> Result<(), StorageError>;

    /// Stores `record` as the snapshot of agent `agent_id` on this writer's
    /// partition, in the open unit of work, replacing the agent's earlier
    /// snapshot, also one put in the same unit of work. Visible to
    /// [`SnapshotRead::load`] once the unit of work commits; gone if it is
    /// aborted or the writer is fenced. There is no delete: an erased agent's
    /// snapshot is replaced by [`SnapshotRecord::erased_marker`].
    ///
    /// Fails with [`StorageError::Config`] if `agent_id` holds U+0000.
    fn put_snapshot(&self, agent_id: &str, record: &SnapshotRecord) -> Result<(), StorageError>;

    /// Stores `offset` as the watermark of this writer's partition, in the
    /// open unit of work: the journal offset from which a replay that starts
    /// from the snapshots must read. Visible to [`SnapshotRead::load`] once
    /// the unit of work commits; gone if it is aborted or the writer is
    /// fenced. Accepts any value, a lower one than the last included; the
    /// last one put in a unit of work wins.
    fn put_watermark(&self, offset: i64) -> Result<(), StorageError>;

    /// In the open unit of work, removes the payload and headers of every
    /// command record of this writer's partition whose key is `agent_id`,
    /// keeping the records, their offsets and keys: such a record is then
    /// read and delivered as a command with an empty payload and no headers.
    ///
    /// What a backend does is its own, and stated by it: PostgreSQL does
    /// this; Kafka cannot rewrite a record and does nothing (commands age
    /// out with the commands topic's retention).
    fn erase_commands(&self, agent_id: &str) -> Result<(), StorageError>;

    /// Makes everything appended since `begin` visible, together with the fact that
    /// this partition's commands below `next_offset` are consumed. All or nothing.
    ///
    /// The position stored is `next_offset` as given, also when it is lower
    /// than the previous one. What the commit wrote is visible to readers no
    /// later than it returns `Ok` (on Kafka, possibly a moment later; see the
    /// module documentation).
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
/// and receivers tell duplicates apart by a command id header. A backend that
/// can tell that it could not be reached for now fails a send with
/// [`StorageError::Abortable`]; the sink stays usable.
///
/// A record over [`Storage::max_record_bytes`] (key, payload and headers
/// together) fails with [`StorageError::RecordTooLarge`] and stores nothing;
/// one of `max_record_bytes() - 4096` bytes is accepted. A sink of, or a
/// send to, an agent type [`Storage::ensure`] has not set up may fail with
/// [`StorageError::Config`]; it never delivers to another agent type.
pub trait CommandSink: Send + Sync {
    /// Sends a command keyed by `agent_id` with the given headers (for example
    /// [`crate::headers::KIND`], [`crate::headers::CODEC`],
    /// [`crate::headers::CALL_ID`], [`crate::headers::COMMAND_ID`]) to the
    /// partition [`crate::partition_for`] of the key, and returns that
    /// partition and the command's offset. Commands sent one after another
    /// to the same partition keep their order.
    ///
    /// Fails with [`StorageError::Config`], and stores nothing, if
    /// `agent_id` ([`crate::check_agent_id`]) or a header name
    /// ([`crate::check_header_names`]) holds U+0000. Header values are not
    /// checked.
    fn send<'a>(
        &'a self,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>>;

    /// Like [`CommandSink::send`], but to `partition` whatever the key maps
    /// to. For records that must land where an agent's journal already is,
    /// such as an LLM result sent to the partition of its intent.
    ///
    /// Refuses U+0000 as [`CommandSink::send`] does: in `agent_id` or a
    /// header name it fails with [`StorageError::Config`] and stores
    /// nothing.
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
    ///
    /// Fails with [`StorageError::Config`], and stores nothing, if a header
    /// name holds U+0000 ([`crate::check_header_names`]). The key is not
    /// checked: a key holding U+0000 may be stored, and how such a record
    /// is delivered is the backend's (PostgreSQL dead-letters it as
    /// [`crate::DeadReason::BadKey`]).
    fn send_raw<'a>(
        &'a self,
        partition: i32,
        key: Option<&'a [u8]>,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a [u8])],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>>;
}

/// Some of a journal partition's records, as [`JournalRead::read_chunk`]
/// returns them.
#[derive(Clone, PartialEq)]
pub struct JournalChunk {
    /// The records with their offsets, in offset order.
    pub records: Vec<(i64, Envelope)>,
    /// The offset to read on from; `None` once the read reached the
    /// partition's end.
    pub next: Option<i64>,
}

/// Shows how many records the chunk holds, never the records: their
/// payloads are the agents' data.
impl fmt::Debug for JournalChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JournalChunk")
            .field("records", &self.records.len())
            .field("next", &self.next)
            .finish()
    }
}

/// Reads an agent type's records up to their current end, then stops. Every
/// read returns committed records only, each partition in offset order.
///
/// Kafka's reader stops at the end of what is decided: on a partition
/// another writer keeps committing to, [`JournalRead::read_partition`] may
/// not end, and [`JournalRead::offsets`] may for a moment not include a
/// record whose commit returned. Both follow from the transaction markers
/// being written after the commit is acknowledged (see the module
/// documentation), an accepted Kafka exception.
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

    /// Reads at most `max` journal records of one partition from
    /// `from_offset`, for a caller that must not hold the whole partition.
    ///
    /// Reading on from each chunk's [`JournalChunk::next`], starting at 0,
    /// yields exactly what [`JournalRead::read_partition`] from 0 returns. A
    /// chunk holds fewer than `max` records only if its `next` is `None`; one
    /// of exactly `max` may be the last and still have a `next`, whose read
    /// is then empty with `next` `None`.
    ///
    /// The end, the precondition (open the partition's writer first) and the
    /// failure for a `from_offset` below the first offset still stored are
    /// those of [`JournalRead::read_partition`]. Fails with
    /// [`StorageError::Config`] if `max` is 0.
    fn read_chunk<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
        max: usize,
    ) -> BoxFuture<'a, Result<JournalChunk, StorageError>>;

    /// The (start, end) offsets of one journal partition: the first offset
    /// still stored, and an offset above every record written so far, at
    /// which [`JournalRead::read_partition`] stops once the partition's
    /// writer is open.
    fn offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<(i64, i64), StorageError>>;

    /// Every record of one commands partition, from the first: every command
    /// ever sent to it, consumed or not (on Kafka, every one still within the
    /// topic's retention). A record [`CommandSource::next`]
    /// would yield as [`ConsumerEvent::Dead`] is an `Err` with its reason.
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

    /// A page of the committed outputs of agent `agent_id`, in sequence
    /// order: at most `limit` of them, from the first stored one, or from
    /// where `cursor`, a [`Page::next`] of this listing made by the same
    /// backend, left off. Opens no writer.
    ///
    /// [`Page::more`] is `false` when the read reached the present end
    /// without filling `limit`; a later call with [`Page::next`] then
    /// returns what was committed since.
    ///
    /// At most `max_scan` stored records are read per call where the
    /// backend has no index by agent, so a page may hold fewer than `limit`
    /// items, also none, with [`Page::more`] set: Kafka walks the agent's
    /// partition ([`crate::partition_for`]); PostgreSQL reads by its index
    /// on agent and sequence, and `max_scan` does not bind. An agent's
    /// outputs must have been appended in sequence order, as the runtime
    /// appends them.
    ///
    /// Fails with [`StorageError::Config`] if `limit` or `max_scan` is 0,
    /// if the cursor does not parse, if the agent type has not been set up,
    /// or if `agent_type` or `agent_id` holds U+0000.
    fn read_agent_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        agent_id: &'a str,
        cursor: Option<&'a str>,
        limit: usize,
        max_scan: usize,
    ) -> BoxFuture<'a, Result<Page<OutputMessage>, StorageError>>;

    /// A page of the agent type's dead-lettered records, as
    /// [`JournalRead::read_dead`] returns them and in its order within the
    /// page: at most `limit` of them, from the first, or from where
    /// `cursor`, a [`Page::next`] of this listing made by the same backend,
    /// left off. The cursor holds a position in every partition, so a later
    /// call returns what was committed since to any of them. Reads at most
    /// `limit` records and opens no writer.
    ///
    /// [`Page::more`] is `false` when the read reached the present end of
    /// every partition without filling `limit`.
    ///
    /// Fails with [`StorageError::Config`] if `limit` is 0, if the cursor
    /// does not parse, if the agent type has not been set up, or if
    /// `agent_type` holds U+0000.
    fn read_dead_page<'a>(
        &'a self,
        agent_type: &'a str,
        cursor: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Page<DeadRecord>, StorageError>>;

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

/// Reads the committed agent keys, which [`PartitionWriter::put_key`] and
/// [`PartitionWriter::delete_key`] write.
pub trait KeyRead: Send + Sync {
    /// The committed key of each agent of one partition. Keys written by a
    /// unit of work that is still open, was aborted or was fenced are not
    /// returned.
    ///
    /// Open the partition's writer first ([`CommandSource::open_partition`]),
    /// as for [`JournalRead::read_partition`], so that no unit of work of an
    /// earlier writer can still commit a key.
    fn load<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<AgentKeys, StorageError>>;
}

/// The committed snapshots and watermark of one partition, as
/// [`SnapshotRead::load`] returns them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSnapshots {
    /// The last committed watermark; `None` if none was ever committed.
    pub watermark: Option<i64>,
    /// The latest committed snapshot of each agent, by agent id, in no fixed
    /// order.
    pub snapshots: Vec<(String, SnapshotRecord)>,
}

/// The committed snapshots of one partition, read a page at a time, as
/// [`SnapshotRead::scan`] starts it.
pub trait SnapshotScan: Send {
    /// The partition's last committed watermark, as [`SnapshotRead::load`]
    /// gives it; never newer than the snapshots of the pages.
    fn watermark(&self) -> Option<i64>;

    /// The next at most `max` snapshots. Over all pages, the latest committed
    /// snapshot of each agent comes exactly once, by agent id, in no fixed
    /// order. A page shorter than `max` is the last; every page after the
    /// last is empty.
    ///
    /// Dropping the future before it completes, or an error, loses no
    /// snapshot: the next call returns what this one would have. Fails with
    /// [`StorageError::Config`] if `max` is 0.
    fn next_page(
        &mut self,
        max: usize,
    ) -> BoxFuture<'_, Result<Vec<(String, SnapshotRecord)>, StorageError>>;

    /// The next at most `max` heads ([`SnapshotRecord::head`]) of the
    /// snapshots the pages return, for a caller that looks at every snapshot
    /// before it reads one. A backend whose start of the scan reads every
    /// record gives them without reading again. The rules are those of
    /// [`SnapshotScan::next_page`]; heads and pages advance separately.
    fn next_heads(
        &mut self,
        max: usize,
    ) -> BoxFuture<'_, Result<Vec<(String, SnapshotHead)>, StorageError>>;

    /// Makes [`SnapshotScan::next_page`] start over from the first page, to
    /// return every snapshot once more. The heads are not affected.
    fn rewind(&mut self);
}

/// Reads the committed snapshots and watermarks, which
/// [`PartitionWriter::put_snapshot`] and [`PartitionWriter::put_watermark`]
/// write.
pub trait SnapshotRead: Send + Sync {
    /// The latest committed snapshot of each agent of one partition, and the
    /// partition's last committed watermark. Writes of a unit of work that is
    /// still open, was aborted or was fenced are not returned.
    ///
    /// Open the partition's writer first ([`CommandSource::open_partition`]),
    /// as for [`KeyRead::load`], so that no unit of work of an earlier writer
    /// can still commit.
    fn load<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<PartitionSnapshots, StorageError>>;

    /// Starts reading what [`SnapshotRead::load`] returns a page at a time,
    /// for a caller that must not hold every snapshot. The precondition (open
    /// the partition's writer first) and the errors are those of
    /// [`SnapshotRead::load`]; a stored record that cannot be read may fail
    /// the page that would hold it instead of the start.
    fn scan<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Box<dyn SnapshotScan>, StorageError>>;
}

/// Where a follower starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowFrom {
    /// After the last record committed when the follower is opened. (On
    /// Kafka, a record whose commit returned a moment before may still be
    /// yielded; see the module documentation.)
    End,
    /// At the first record stored above this offset, whether or not a record
    /// is stored, or ever was, at the offset itself: that of a record already
    /// seen, say, or one below the next to read. What an offset past the partition's end does
    /// is the backend's own: the follower fails, or waits for that offset.
    /// A negative offset is before every record: the follower starts at the
    /// first one stored, or waits for it.
    After(i64),
}

/// Follows one journal partition's committed records
/// ([`Storage::follow_journal`]): each once, in offset order, never one that
/// is not committed.
///
/// A follower can always be replaced without a gap or a repetition, also one
/// that has failed or has returned nothing yet: open another with
/// [`FollowFrom::After`]`(follower.next_offset() - 1)`. Only records deleted
/// in the meantime are missing then.
pub trait JournalFollow: Send {
    /// Waits until at least one record is committed past the follower's
    /// position and returns those available, in offset order, at most `max`.
    ///
    /// Dropping the future before it completes loses nothing: the next call
    /// returns what this one would have. Fails with [`StorageError::Config`]
    /// if `max` is 0, which changes nothing.
    ///
    /// Any other error is returned after the records received before it, and
    /// no error skips or repeats a record:
    ///
    /// - A failure to reach or read the storage (a connection lost or
    ///   refused, a timeout, a failed statement) does not end the follower.
    ///   Each is returned once, and the next call goes on from the same
    ///   position. While the storage stays away, calls may fail again and
    ///   again, so a caller should pause between them. A backend that
    ///   connects to several servers may report one of them out of reach
    ///   while the partition can still be followed.
    /// - An error about a record or the position itself ends the follower: a
    ///   record that cannot be decoded, a position no longer in the log, a
    ///   partition gone or no longer permitted, or an error the backend does
    ///   not know to pass. Every later call fails at once.
    ///
    /// A caller need not tell them apart: it may call again and, if that
    /// fails too, open another follower at [`JournalFollow::next_offset`].
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<(i64, Envelope)>, StorageError>>;

    /// The offset of the next record this follower returns or, as offsets
    /// need not be dense, one between it and the last record returned. Valid
    /// from the open, also at [`FollowFrom::End`] with nothing returned, and
    /// after any error; moved only by the records [`JournalFollow::next`]
    /// returns. `FollowFrom::After(next_offset() - 1)` goes on exactly here.
    fn next_offset(&self) -> i64;
}

/// Follows one partition's committed outputs ([`Storage::follow_outputs`]),
/// as [`JournalFollow`] does journal records.
pub trait OutputFollow: Send {
    /// As [`JournalFollow::next`], for outputs.
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<OutputMessage>, StorageError>>;

    /// As [`JournalFollow::next_offset`], in the offsets of the outputs
    /// ([`OutputMessage::offset`]).
    fn next_offset(&self) -> i64;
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
        let keys: Option<Arc<dyn KeyRead>> = None;
        let snapshots: Option<Arc<dyn SnapshotRead>> = None;
        let scan: Option<Box<dyn SnapshotScan>> = None;
        let journal: Option<Box<dyn JournalFollow>> = None;
        let outputs: Option<Box<dyn OutputFollow>> = None;
        assert!(
            storage.is_none()
                && source.is_none()
                && writer.is_none()
                && keys.is_none()
                && snapshots.is_none()
                && scan.is_none()
                && journal.is_none()
                && outputs.is_none()
        );
    }

    #[test]
    fn journal_chunk_debug_shows_no_payload() {
        let chunk = JournalChunk {
            records: vec![(
                4,
                Envelope {
                    payload: b"secret".to_vec(),
                    ..Default::default()
                },
            )],
            next: Some(5),
        };
        assert_eq!(
            format!("{chunk:?}"),
            "JournalChunk { records: 1, next: Some(5) }"
        );
    }
}
