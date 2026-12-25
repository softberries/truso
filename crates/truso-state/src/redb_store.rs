//! A store on redb: one table of byte keys to byte values in one file.

use std::path::Path;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use crate::{Entry, StateError, StateStore, WriteOp};

/// The single table holding every entry.
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("state");

/// Name of the database file inside the store directory.
const FILE: &str = "state.redb";

/// Name of the file a first creation builds the database in, before it is
/// renamed to [`FILE`].
const TEMP_FILE: &str = "state.redb.tmp";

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
    ///
    /// A new database is built under a temporary name, made durable and
    /// only then renamed into place, so a crash during the first creation
    /// leaves no database file, only a temporary one that the next open
    /// removes. A database file that exists is opened as it is: if it does
    /// not open, the error is returned and the file is left alone.
    pub fn open(dir: &Path) -> Result<Self, StateError> {
        std::fs::create_dir_all(dir)
            .map_err(|e| backend(format_args!("create {}", dir.display()), e))?;
        let path = dir.join(FILE);
        let temp = dir.join(TEMP_FILE);
        // Left by a creation that did not finish; it never held data.
        match std::fs::remove_file(&temp) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(backend(format_args!("remove {}", temp.display()), e));
            }
            _ => {}
        }
        let exists = path
            .try_exists()
            .map_err(|e| backend(format_args!("check {}", path.display()), e))?;
        if !exists {
            create(dir, &temp, &path)?;
        }
        let db = Database::create(&path)
            .map_err(|e| backend(format_args!("open {}", path.display()), e))?;
        let store = RedbStore { db };
        // Readers need the table to exist.
        create_table(&store.db)?;
        Ok(store)
    }
}

/// Creates an empty database with its table at `temp`, makes it durable,
/// renames it to `path` and syncs `dir`, so that `path` names either nothing
/// or a whole database.
fn create(dir: &Path, temp: &Path, path: &Path) -> Result<(), StateError> {
    let db = Database::create(temp)
        .map_err(|e| backend(format_args!("create {}", temp.display()), e))?;
    // The commit is durable (`Durability::Immediate`, the default).
    create_table(&db)?;
    db.close()
        .map_err(|e| backend(format_args!("close {}", temp.display()), e))?;
    sync(temp)?;
    std::fs::rename(temp, path).map_err(|e| {
        backend(
            format_args!("rename {} to {}", temp.display(), path.display()),
            e,
        )
    })?;
    // Makes the rename itself durable.
    sync(dir)
}

/// Syncs the file or directory at `path` to disk.
fn sync(path: &Path) -> Result<(), StateError> {
    std::fs::File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| backend(format_args!("sync {}", path.display()), e))
}

/// Creates the store's table in `db` if it does not exist, in a committed
/// write transaction.
fn create_table(db: &Database) -> Result<(), StateError> {
    let txn = db.begin_write().map_err(|e| backend("begin write", e))?;
    txn.open_table(TABLE)
        .map_err(|e| backend("open table", e))?;
    txn.commit().map_err(|e| backend("commit", e))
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

    fn scan_range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<Entry>, StateError> {
        if start >= end {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read().map_err(|e| backend("begin read", e))?;
        let table = txn
            .open_table(TABLE)
            .map_err(|e| backend("open table", e))?;
        table
            .range(start..end)
            .map_err(|e| backend("range", e))?
            .take(limit)
            .map(|item| {
                let (key, value) = item.map_err(|e| backend("range item", e))?;
                Ok((key.value().to_vec(), value.value().to_vec()))
            })
            .collect()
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Size of the torn `state.redb` a kill during redb's first creation left
    /// in the local reproduction of the chaos failure: redb's initial layout,
    /// zero-filled, without the magic number.
    const TORN_LEN: usize = 73_728;

    #[test]
    fn leftover_torn_temp_file_is_removed_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let temp = dir.path().join(TEMP_FILE);
        std::fs::write(&temp, vec![0u8; TORN_LEN]).unwrap();

        let mut store = RedbStore::open(dir.path()).unwrap();
        store
            .write(vec![WriteOp::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }])
            .unwrap();

        assert!(!temp.exists(), "the torn temp file is still there");
        assert_eq!(store.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn created_store_reopens_with_its_data() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = RedbStore::open(dir.path()).unwrap();
            assert!(dir.path().join(FILE).exists());
            assert!(!dir.path().join(TEMP_FILE).exists());
            store
                .write(vec![WriteOp::Put {
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }])
                .unwrap();
        }
        let store = RedbStore::open(dir.path()).unwrap();
        assert_eq!(store.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
        assert!(!dir.path().join(TEMP_FILE).exists());
    }
}
