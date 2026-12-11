//! Truso local state store: an embedded key-value store per owned partition.
//!
//! A store is a rebuildable cache of what the partition's journal already
//! holds, never a source of truth: the runtime writes it after each committed
//! transaction and wipes it whenever it cannot be trusted. This crate knows
//! nothing about Kafka or agents; it stores bytes under byte keys.
//!
//! Every implementation must pass [`contract::run_all`] (and, if it persists,
//! [`contract::run_reopen`]).

pub mod contract;
mod memory;

use std::path::Path;

pub use memory::MemoryStore;

/// Failure of a store operation.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StateError {
    /// A key is empty. Empty keys are invalid in every implementation.
    #[error("empty key")]
    EmptyKey,
    /// The storage backend failed.
    #[error("state store backend error: {0}")]
    Backend(String),
}

/// A key and its value, as [`StateStore::scan_prefix`] returns them.
pub type Entry = (Vec<u8>, Vec<u8>);

/// One operation of a [`StateStore::write`] batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    /// Sets `key` to `value`.
    Put {
        /// The key; must not be empty.
        key: Vec<u8>,
        /// The value.
        value: Vec<u8>,
    },
    /// Removes `key` if present.
    Delete {
        /// The key; must not be empty.
        key: Vec<u8>,
    },
}

impl WriteOp {
    /// The key the operation acts on.
    pub fn key(&self) -> &[u8] {
        match self {
            WriteOp::Put { key, .. } | WriteOp::Delete { key } => key,
        }
    }
}

/// An ordered key-value store with atomic batch writes.
pub trait StateStore: Send + 'static {
    /// The value of `key`, if any.
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError>;

    /// Applies `batch` in order, atomically: on return either every operation
    /// is applied and durable, or (on `Err`) none is visible.
    fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError>;

    /// Every entry whose key starts with `prefix`, ascending by key.
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError>;

    /// Removes every entry.
    fn clear(&mut self) -> Result<(), StateError>;
}

/// Which [`StateStore`] implementation to open.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoreKind {
    /// [`MemoryStore`]: nothing survives the process.
    #[default]
    Memory,
}

/// Opens a store of `kind` in directory `dir`.
///
/// [`StoreKind::Memory`] ignores `dir` and always starts empty.
pub fn open(kind: StoreKind, dir: Option<&Path>) -> Result<Box<dyn StateStore>, StateError> {
    let _ = dir;
    match kind {
        StoreKind::Memory => Ok(Box::new(MemoryStore::default())),
    }
}
