//! A store on RocksDB: the default column family of one database directory.

use std::path::Path;

use rocksdb::{DB, Direction, IteratorMode, Options, ReadOptions, WriteBatch, WriteOptions};

use crate::{Entry, StateError, StateStore, WriteOp};

/// A [`StateStore`] on [RocksDB](https://docs.rs/rocksdb): every
/// [`StateStore::write`] is one [`WriteBatch`] written with `sync` on, so the
/// write-ahead log is flushed to disk before `write` returns.
pub struct RocksDbStore {
    db: DB,
    write_options: WriteOptions,
}

impl RocksDbStore {
    /// Opens the store in `dir`, creating the directory and the database if
    /// they do not exist.
    pub fn open(dir: &Path) -> Result<Self, StateError> {
        let mut options = Options::default();
        options.create_if_missing(true);
        let db = DB::open(&options, dir)
            .map_err(|e| backend(format_args!("open {}", dir.display()), e))?;
        let mut write_options = WriteOptions::default();
        write_options.set_sync(true);
        Ok(RocksDbStore { db, write_options })
    }
}

fn backend(context: impl std::fmt::Display, e: impl std::fmt::Display) -> StateError {
    StateError::Backend(format!("rocksdb: {context}: {e}"))
}

impl StateStore for RocksDbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
        self.db.get(key).map_err(|e| backend("get", e))
    }

    fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
        // Validate the whole batch first, so a failure leaves nothing applied.
        if batch.iter().any(|op| op.key().is_empty()) {
            return Err(StateError::EmptyKey);
        }
        let mut write_batch = WriteBatch::default();
        for op in batch {
            match op {
                WriteOp::Put { key, value } => write_batch.put(key, value),
                WriteOp::Delete { key } => write_batch.delete(key),
            }
        }
        self.db
            .write_opt(write_batch, &self.write_options)
            .map_err(|e| backend("write", e))
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
        let mut entries = Vec::new();
        for item in self
            .db
            .iterator(IteratorMode::From(prefix, Direction::Forward))
        {
            let (key, value) = item.map_err(|e| backend("iterate", e))?;
            if !key.starts_with(prefix) {
                break;
            }
            entries.push((key.into_vec(), value.into_vec()));
        }
        Ok(entries)
    }

    fn scan_range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<Entry>, StateError> {
        let mut entries = Vec::new();
        if limit == 0 || start >= end {
            return Ok(entries);
        }
        let mut options = ReadOptions::default();
        options.set_iterate_upper_bound(end);
        // Not `DB::iterator`: it moves on to the next key before it returns
        // one, so it would read past `limit`.
        let mut iter = self.db.raw_iterator_opt(options);
        iter.seek(start);
        while let Some((key, value)) = iter.item() {
            entries.push((key.to_vec(), value.to_vec()));
            if entries.len() == limit {
                break;
            }
            iter.next();
        }
        iter.status().map_err(|e| backend("iterate", e))?;
        Ok(entries)
    }

    fn clear(&mut self) -> Result<(), StateError> {
        let mut write_batch = WriteBatch::default();
        for item in self.db.iterator(IteratorMode::Start) {
            let (key, _) = item.map_err(|e| backend("iterate", e))?;
            write_batch.delete(key);
        }
        self.db
            .write_opt(write_batch, &self.write_options)
            .map_err(|e| backend("clear", e))
    }
}
