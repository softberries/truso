//! Truso node runtime: consumer-group membership, partition lifecycle and the
//! transactional consume-process-produce loop.
//!
//! The node reaches storage only through the `truso-storage` traits, given
//! to [`NodeBuilder::storage`]; with Kafka, a unit of work is a Kafka
//! transaction.
//!
//! Commands are processed in transactions that append the steps'
//! journal records and outputs and commit the command offset. A transaction
//! holds the commands of one partition that arrived together, up to the
//! limits of [`BatchOptions`] (by default 64 commands or 5 ms; one command
//! per transaction when batching is off); it commits or aborts as a whole,
//! and in-memory state changes only after it commits.
//!
//! Metrics, through the `metrics` crate facade: `truso_step_seconds`
//! (histogram of each step's duration, label `agent_type`),
//! `truso_commit_seconds` (histogram of each transaction's commit, retries
//! included), `truso_batch_commands` (histogram of the commands per
//! transaction) and `truso_slow_handle_total` (counter of steps slower than
//! [`AgentOptions::slow_handle`]), and `truso_snapshot_blocked_total`
//! (counter of stragglers whose snapshot could not be written, per forced
//! pass; see [`SnapshotPolicy::max_lag`]). They are recorded only if the embedding
//! application installs a recorder. Passivation has its own, below.
//!
//! Each owned partition has a local state store ([`StateStore`]), a cache of
//! its journal: after each committed transaction, the state of every agent
//! the transaction changed, the journal offsets of their new records and the
//! next journal offset to apply are written to it, in one write. Taking over a partition loads the store and
//! replays only the journal from that offset on; a store that does not match
//! the journal is wiped and rebuilt from the whole journal.
//!
//! An agent not in use leaves memory by its type's [`Passivation`] policy,
//! after the store holds its state, and is read back from the store when a
//! command, firing or outcome names it, or its snapshot is due. A store that
//! keeps its data in memory turns the policy off. Metrics, each with the
//! label `agent_type`: `truso_resident_agents` and `truso_resident_bytes`
//! (gauges of what the node holds in memory), `truso_passivated_total`
//! (counter of evictions, label `reason`: `idle`, `count` or `bytes`),
//! `truso_activated_total` (counter of agents read back),
//! `truso_activation_seconds` (histogram of each such read) and
//! `truso_passivation_thrash_total` (counter of agents read back within a
//! second of their eviction for a limit: the limit is too small).
//!
//! A commands record the node cannot process (no key, a key or header that is
//! not UTF-8, a key that hashes to another partition, a record over the size
//! limit, a panic while folding the step) is dead-lettered (with Kafka, to
//! the topic `truso.<name>.dead`) in the transaction that commits its offset.
//!
//! Effects (LLM and tool calls) run after their step commits, outside the
//! transaction, and their outcomes come back as commands. LLM calls still
//! pending when a partition is taken over are run again; tool calls are run
//! by their tool's declared semantics (decisions 032, 034).
//!
//! The LLM calls, regenerations, `Idempotent` tool calls and status questions
//! of a node, over all its agent types, share one limit on how many run at
//! once ([`NodeBuilder::max_concurrent_effects`], default
//! [`DEFAULT_MAX_CONCURRENT_EFFECTS`]). An `AtMostOnce` or `Queryable` tool
//! call ordered by a commit is not limited and never waits. A place is held
//! from the first attempt until the outcome is sent, pauses between attempts
//! included, so calls to a provider that does not answer can hold every
//! place, by default for about 54 minutes (5 attempts of 10 minutes each and
//! 4 pauses of at most 60 s), and keep the other limited effects of the node
//! waiting; see the setting. While calls wait longer than 5 s, a warning is
//! logged at most every 30 s.
//!
//! The metrics of the limit, without labels: `truso_effects_running` (gauge
//! of the effects in progress, limited or not, so it can be over the limit),
//! `truso_effects_queued` (gauge of calls waiting for a place) and
//! `truso_effect_queue_seconds` (histogram of the time waited for each place
//! taken, 0 if one was free; a call that is not limited records none, but a
//! `Queryable` call's later status question is recorded like any other). The
//! gauges are first set when an effect starts or waits; several nodes in one
//! process write the same gauges.

mod batch;
mod blobs;
mod clock;
mod crypt;
mod dispatch;
pub mod failpoint;
pub mod golden;
mod limit;
mod node;
mod partition;
mod recovery;
mod regenerate;
mod resident;
mod runner;
mod signal;
mod snapshots;
mod store;
mod targets;
#[cfg(test)]
mod test_support;
mod timers;
mod tools;

pub use batch::BatchOptions;
pub use blobs::{BLOB_THRESHOLD, BlobOptions};
pub use clock::{Clock, SystemClock};
pub use node::{AgentOptions, DEFAULT_MAX_CONCURRENT_EFFECTS, Node, NodeBuilder};
pub use resident::Passivation;
pub use signal::stop_signal;
pub use snapshots::SnapshotPolicy;
pub use truso_blob::{BlobError, BlobStore};
pub use truso_state::{StateError, StateStore, StoreKind};

use truso_core::ReplayError;
use truso_storage::StorageError;

/// Failure of a node.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// A storage operation failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A journal record could not be folded into agent state.
    #[error("replay of {agent_type} partition {partition} agent {agent} failed: {source}")]
    Replay {
        /// Agent type name.
        agent_type: String,
        /// Journal partition.
        partition: i32,
        /// Id of the agent the record belongs to.
        agent: String,
        /// What went wrong.
        source: ReplayError,
    },
    /// A partition's local state store failed. A failed write after a
    /// commit leaves the store behind the journal; the next takeover of the
    /// partition replays the difference. Also a stored timer that does not
    /// decode: the store is marked untrusted, so the next owner that opens it
    /// rebuilds it from the journal; the text never holds the timer's id.
    #[error("state store of {agent_type} partition {partition} failed: {source}")]
    State {
        /// Agent type name.
        agent_type: String,
        /// Partition whose store failed.
        partition: i32,
        /// What went wrong.
        source: StateError,
    },
    /// An agent's state could not be encoded for the local state store.
    #[error("state of {agent_type} agent {agent} does not encode: {reason}")]
    StateEncode {
        /// Agent type name.
        agent_type: String,
        /// Agent id.
        agent: String,
        /// What went wrong.
        reason: String,
    },
    /// An agent's cell in the local state store does not decode. The store
    /// is marked untrusted: the next owner of the partition that opens it
    /// wipes it and rebuilds it from the journal. The reason never holds the
    /// agent's state.
    #[error(
        "stored cell of {agent_type} partition {partition} agent {agent} does not decode: {reason}"
    )]
    StoredCell {
        /// Agent type name.
        agent_type: String,
        /// Partition of the agent.
        partition: i32,
        /// Agent id.
        agent: String,
        /// What went wrong.
        reason: String,
    },
    /// A partition's writer was fenced and the partition was neither revoked
    /// nor assigned again within the grace period (decision 029): no other
    /// node took it over, for example because storage aborted a unit of
    /// work that was open too long. The node stops so that its partitions
    /// are shared out again.
    #[error(
        "{agent_type} partition {partition} was fenced and not taken over within the grace period"
    )]
    FencedWithoutTakeover {
        /// Agent type name.
        agent_type: String,
        /// The fenced partition.
        partition: i32,
    },
    /// A journal payload could not be stored in or fetched from the blob
    /// store (decision 038). Before a commit, nothing was committed; on
    /// recovery, the partition is not opened. A journal record that holds a
    /// blob reference when no blob store is configured is reported with
    /// [`BlobError::Config`]. For an agent's snapshot, `seq` is the
    /// snapshot's `next_seq`.
    #[error("blob of agent {agent_id} record {seq}: {source}")]
    Blob {
        /// Id of the agent the record belongs to.
        agent_id: String,
        /// The record's seq.
        seq: u64,
        /// What went wrong.
        source: BlobError,
    },
    /// The payload of a command could not be fetched from the blob store
    /// (decision 038): the store stayed unavailable through its retries, or
    /// is misconfigured. Nothing of the command was committed; the next
    /// owner of the partition processes it again.
    #[error("blob of {agent_type} command {partition}:{offset}: {source}")]
    CommandBlob {
        /// Agent type name.
        agent_type: String,
        /// Commands partition of the command.
        partition: i32,
        /// Offset of the command in that partition.
        offset: i64,
        /// What went wrong.
        source: BlobError,
    },
    /// A journal record sealed with its agent's key did not open: it was
    /// altered, or moved to another agent, seq or kind. On recovery, the
    /// partition is not opened. Names the record only.
    #[error("record {seq} of agent {agent_id} does not decrypt")]
    Decrypt {
        /// Id of the agent the record belongs to.
        agent_id: String,
        /// The record's seq.
        seq: u64,
    },
    /// An agent's snapshot could not be built (its cell does not encode, its
    /// stored cell does not decode or it could not be sealed; nothing of the unit of work was committed) or,
    /// on recovery, read (its payload does not decode or does not match the
    /// record, its blob cannot be fetched; the partition is not opened). The
    /// reason never holds the agent's state.
    #[error("snapshot of {agent_type} partition {partition} agent {agent} failed: {reason}")]
    Snapshot {
        /// Agent type name.
        agent_type: String,
        /// Partition of the agent.
        partition: i32,
        /// Agent id.
        agent: String,
        /// What went wrong.
        reason: String,
    },
    /// A snapshot of a partition being recovered has a schema version or
    /// format newer than this node's: the partition is not opened
    /// (decision 007, nodes refuse newer versions). Names the first such
    /// agent in id order.
    #[error(
        "snapshot of {agent_type} partition {partition} agent {agent} has schema version \
         {found_schema} and format {found_format}, newer than this node's schema version \
         {node_schema} and format {node_format}"
    )]
    SnapshotVersion {
        /// Agent type name.
        agent_type: String,
        /// Partition being recovered.
        partition: i32,
        /// Id of the agent whose snapshot is newer.
        agent: String,
        /// The snapshot's schema version.
        found_schema: u32,
        /// The snapshot's format.
        found_format: u32,
        /// The agent type's schema version on this node.
        node_schema: u32,
        /// The snapshot format this node writes, the newest it reads.
        node_format: u32,
    },
    /// The journal of a partition being recovered starts above the offset
    /// recovery must read from (the watermark, or 0 without one): records
    /// recovery needs are gone. The partition is not opened.
    #[error(
        "journal of {agent_type} partition {partition} starts at offset {start}, above offset \
         {needed} recovery needs"
    )]
    Truncated {
        /// Agent type name.
        agent_type: String,
        /// Partition being recovered.
        partition: i32,
        /// The offset recovery must read the journal from.
        needed: i64,
        /// The first offset the journal still holds.
        start: i64,
    },
    /// The journal of a partition being recovered from its snapshots ends
    /// below the offset its watermark and snapshots show it reached: the
    /// journal was cut at its tail or recreated while the snapshots were
    /// kept, so it no longer holds the records the snapshots cover. The
    /// partition is not opened: its state could no longer be rebuilt from
    /// the journal.
    #[error(
        "journal of {agent_type} partition {partition} ends at offset {end}, below offset \
         {needed} its watermark and snapshots cover"
    )]
    SnapshotsAhead {
        /// Agent type name.
        agent_type: String,
        /// Partition being recovered.
        partition: i32,
        /// The lowest journal end the watermark and the snapshots imply:
        /// the watermark, or the number of journal records the snapshots
        /// cover if that is higher.
        needed: i64,
        /// The journal's end offset.
        end: i64,
    },
    /// The node is misconfigured.
    #[error("configuration error: {0}")]
    Config(String),
    /// An agent type's processing task ended abnormally (for example it panicked).
    #[error("agent runner failed: {0}")]
    Runner(String),
}
