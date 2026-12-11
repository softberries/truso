//! A store on redb: one table of byte keys to byte values in one file.

use std::path::Path;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use crate::{Entry, StateError, StateStore, WriteOp};

/// The single table holding every entry.
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("state");

/// Name of the database file inside the store directory.
const FILE: &str = "state.redb";

/// A [`StateStore`] on [redb](https://docs.rs/redb): every [`StateStore::write`]
/// is one write transaction, committed with [`redb::Durability::Immediate`]
/// (the default), so the batch is on disk when `write` returns.
#[derive(Debug)]
pub struct RedbStore {
    db: Database,
}

impl RedbStore {
    /// Opens the store in `dir`, creating the directory and the database if
    /// they do not exist.
    pub fn open(dir: &Path) -> Result<Self, StateError> {
        std::fs::create_dir_all(dir)
            .map_err(|e| backend(format_args!("create {}", dir.display()), e))?;
        let path = dir.join(FILE);
        let db = Database::create(&path)
            .map_err(|e| backend(format_args!("open {}", path.display()), e))?;
        let store = RedbStore { db };
        // Readers need the table to exist.
        store.create_table()?;
        Ok(store)
    }

    fn create_table(&self) -> Result<(), StateError> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| backend("begin write", e))?;
        txn.open_table(TABLE)
            .map_err(|e| backend("open table", e))?;
        txn.commit().map_err(|e| backend("commit", e))
    }
}

fn backend(context: impl std::fmt::Display, e: impl std::fmt::Display) -> StateError {
    StateError::Backend(format!("redb: {context}: {e}"))
}

impl StateStore for RedbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
        let txn = self.db.begin_read().map_err(|e| backend("begin read", e))?;
        let table = txn
            .open_table(TABLE)
            .map_err(|e| backend("open table", e))?;
        let value = table.get(key).map_err(|e| backend("get", e))?;
        Ok(value.map(|v| v.value().to_vec()))
    }

    fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
        // Validate the whole batch first, so a failure leaves nothing applied.
        if batch.iter().any(|op| op.key().is_empty()) {
            return Err(StateError::EmptyKey);
        }
        let txn = self
            .db
            .begin_write()
            .map_err(|e| backend("begin write", e))?;
        {
            let mut table = txn
                .open_table(TABLE)
                .map_err(|e| backend("open table", e))?;
            for op in &batch {
                match op {
                    WriteOp::Put { key, value } => {
                        table
                            .insert(key.as_slice(), value.as_slice())
                            .map_err(|e| backend("insert", e))?;
                    }
                    WriteOp::Delete { key } => {
                        table
                            .remove(key.as_slice())
                            .map_err(|e| backend("remove", e))?;
                    }
                }
            }
        }
        // A transaction dropped without commit rolls back: an `Err` above applies nothing.
        txn.commit().map_err(|e| backend("commit", e))
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
        let txn = self.db.begin_read().map_err(|e| backend("begin read", e))?;
        let table = txn
            .open_table(TABLE)
            .map_err(|e| backend("open table", e))?;
        let mut entries = Vec::new();
        for item in table.range(prefix..).map_err(|e| backend("range", e))? {
            let (key, value) = item.map_err(|e| backend("range item", e))?;
            if !key.value().starts_with(prefix) {
                break;
            }
            entries.push((key.value().to_vec(), value.value().to_vec()));
        }
        Ok(entries)
    }

    fn clear(&mut self) -> Result<(), StateError> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| backend("begin write", e))?;
        txn.delete_table(TABLE)
            .map_err(|e| backend("delete table", e))?;
        txn.open_table(TABLE)
            .map_err(|e| backend("open table", e))?;
        txn.commit().map_err(|e| backend("commit", e))
    }
}
