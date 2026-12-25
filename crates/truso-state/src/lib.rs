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
#[cfg(feature = "redb")]
mod redb_store;
#[cfg(feature = "rocksdb")]
mod rocksdb_store;

use std::path::Path;
use std::str::FromStr;

pub use memory::MemoryStore;
#[cfg(feature = "redb")]
pub use redb_store::RedbStore;
#[cfg(feature = "rocksdb")]
pub use rocksdb_store::RocksDbStore;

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
    /// A disk store was asked for without a directory.
    #[error("store kind {0:?} needs a directory")]
    MissingDir(StoreKind),
    /// A store kind name that is unknown, or whose cargo feature is off.
    #[error("unknown store kind {0:?}; this build has: {available}", available = StoreKind::available().join(", "))]
    UnknownKind(String),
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

    /// The entries with `start <= key < end`, ascending by the bytes of the
    /// key (unsigned), at most `limit` of them. Empty for `limit == 0` and for
    /// `start >= end`; an empty `start` begins at the first key. Nothing past
    /// `limit` entries or `end` is read. To page, pass the last key returned
    /// with one `0x00` byte appended as the next `start`.
    fn scan_range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<Entry>, StateError>;

    /// Removes every entry.
    fn clear(&mut self) -> Result<(), StateError>;

    /// Whether the store keeps its data in the process's memory, so that
    /// dropping a value read from it frees nothing.
    fn in_memory(&self) -> bool {
        false
    }
}

/// Which [`StateStore`] implementation to open.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoreKind {
    /// [`MemoryStore`]: nothing survives the process.
    #[default]
    Memory,
    /// [`RedbStore`], on the `redb` cargo feature (on by default).
    #[cfg(feature = "redb")]
    Redb,
    /// [`RocksDbStore`], on the `rocksdb` cargo feature.
    #[cfg(feature = "rocksdb")]
    RocksDb,
}

impl StoreKind {
    /// The names [`FromStr`] accepts in this build.
    pub fn available() -> Vec<&'static str> {
        [
            Some("memory"),
            cfg!(feature = "redb").then_some("redb"),
            cfg!(feature = "rocksdb").then_some("rocksdb"),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

impl FromStr for StoreKind {
    type Err = StateError;

    /// Parses `memory`, `redb` or `rocksdb`; the last two only if the cargo
    /// feature of the same name is on.
    fn from_str(name: &str) -> Result<Self, StateError> {
        match name {
            "memory" => Ok(StoreKind::Memory),
            #[cfg(feature = "redb")]
            "redb" => Ok(StoreKind::Redb),
            #[cfg(feature = "rocksdb")]
            "rocksdb" => Ok(StoreKind::RocksDb),
            other => Err(StateError::UnknownKind(other.to_owned())),
        }
    }
}

/// Opens a store of `kind` in directory `dir`.
///
/// [`StoreKind::Memory`] ignores `dir` and always starts empty. The disk
/// kinds create `dir` if needed, reopen what an earlier store left there, and
/// fail with [`StateError::MissingDir`] if `dir` is `None`. A directory holds
/// one store at a time: a second open of it fails while the first is open.
/// One exception: two first creations of a redb store in the same directory
/// at the same moment are not serialised. Then one of them fails, or both
/// open and one works on a file that is no longer in the directory, so its
/// writes are lost when it closes. The journal is unaffected (a store is a
/// cache of it).
pub fn open(kind: StoreKind, dir: Option<&Path>) -> Result<Box<dyn StateStore>, StateError> {
    match kind {
        StoreKind::Memory => {
            let _ = dir;
            Ok(Box::new(MemoryStore::default()))
        }
        #[cfg(feature = "redb")]
        StoreKind::Redb => Ok(Box::new(RedbStore::open(
            dir.ok_or(StateError::MissingDir(kind))?,
        )?)),
        #[cfg(feature = "rocksdb")]
        StoreKind::RocksDb => Ok(Box::new(RocksDbStore::open(
            dir.ok_or(StateError::MissingDir(kind))?,
        )?)),
    }
}

#[cfg(all(test, any(feature = "redb", feature = "rocksdb")))]
mod tests {
    use super::*;

    /// `run_all` and `run_reopen` on `kind`: each `make` call opens the same
    /// directory, and `run_all`'s fresh store is made by clearing it.
    fn passes_contract(kind: StoreKind) {
        let dir = tempfile::tempdir().unwrap();
        let make = || {
            let mut store = open(kind, Some(dir.path())).unwrap();
            store.clear().unwrap();
            store
        };
        contract::run_all(make);
        contract::run_reopen(|| open(kind, Some(dir.path())).unwrap());
    }

    /// The directory holds one store at a time; a second open fails, whichever
    /// process holds the first.
    fn second_open_fails(kind: StoreKind) {
        let dir = tempfile::tempdir().unwrap();
        let first = open(kind, Some(dir.path())).unwrap();
        assert!(matches!(
            open(kind, Some(dir.path())),
            Err(StateError::Backend(_))
        ));
        drop(first);
        open(kind, Some(dir.path())).unwrap();
    }

    #[cfg(feature = "redb")]
    #[test]
    fn disk_kinds_need_a_directory() {
        assert!(matches!(
            open(StoreKind::Redb, None),
            Err(StateError::MissingDir(StoreKind::Redb))
        ));
    }

    #[cfg(feature = "redb")]
    #[test]
    fn kind_names_parse() {
        assert_eq!("memory".parse::<StoreKind>().unwrap(), StoreKind::Memory);
        assert_eq!("redb".parse::<StoreKind>().unwrap(), StoreKind::Redb);
        let err = "lmdb".parse::<StoreKind>().unwrap_err();
        assert!(err.to_string().contains("memory, redb"), "{err}");
    }

    fn is_not_in_memory(kind: StoreKind) {
        let dir = tempfile::tempdir().unwrap();
        assert!(!open(kind, Some(dir.path())).unwrap().in_memory());
    }

    #[cfg(feature = "redb")]
    #[test]
    fn redb_is_not_in_memory() {
        is_not_in_memory(StoreKind::Redb);
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn rocksdb_is_not_in_memory() {
        is_not_in_memory(StoreKind::RocksDb);
    }

    #[cfg(feature = "redb")]
    #[test]
    fn redb_second_open_fails() {
        second_open_fails(StoreKind::Redb);
    }

    #[cfg(feature = "redb")]
    #[test]
    fn redb_passes_contract() {
        passes_contract(StoreKind::Redb);
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn rocksdb_second_open_fails() {
        second_open_fails(StoreKind::RocksDb);
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn rocksdb_passes_contract() {
        passes_contract(StoreKind::RocksDb);
    }
}
