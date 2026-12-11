//! Truso node runtime: consumer-group membership, partition lifecycle and the
//! transactional consume-process-produce loop.
//!
//! Each command is processed in one Kafka transaction that appends the step's
//! journal records and outputs and commits the command offset. In-memory state
//! changes only after that transaction commits, and is rebuilt from the journal
//! whenever this node takes over a partition.
//!
//! A commands record the node cannot process (no key, a key or header that is
//! not UTF-8, a key that hashes to another partition, a record over the size
//! limit, a panic while folding the step) is written to the dead-letter topic
//! `truso.<name>.dead` in the transaction that commits its offset.
//!
//! Effects (LLM calls) run after their step commits, outside the transaction,
//! and their results come back as commands. Calls still pending when a
//! partition is taken over are run again.

mod clock;
mod dispatch;
pub mod failpoint;
mod node;
mod partition;
mod recovery;
mod runner;

pub use clock::{Clock, SystemClock};
pub use node::{AgentOptions, Node, NodeBuilder};

use truso_core::ReplayError;
use truso_journal::JournalError;

/// Failure of a node.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// A Kafka operation failed.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// A journal record could not be folded into agent state.
    #[error("replay of {agent_type} partition {partition} failed: {source}")]
    Replay {
        /// Agent type name.
        agent_type: String,
        /// Journal partition.
        partition: i32,
        /// What went wrong.
        source: ReplayError,
    },
    /// The node is misconfigured.
    #[error("configuration error: {0}")]
    Config(String),
    /// An agent type's processing task ended abnormally (for example it panicked).
    #[error("agent runner failed: {0}")]
    Runner(String),
}
