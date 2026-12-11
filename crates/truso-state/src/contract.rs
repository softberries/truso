//! Contract tests every [`StateStore`] implementation must pass.
//!
//! Call [`run_all`] from a test of the implementation with a function that
//! returns a fresh, empty store on every call. A store that persists also
//! calls [`run_reopen`] with a function that opens the same directory on
//! every call. Each check panics with a message naming it on failure.

use crate::{StateError, StateStore, WriteOp};

/// Runs every contract check, each on a fresh store from `make`.
pub fn run_all(make: impl Fn() -> Box<dyn StateStore>) {
    get_missing_is_none(make());
    put_then_get(make());
    delete_removes(make());
    batch_is_atomic(make());
    scan_prefix_is_ordered_and_bounded(make());
    clear_empties(make());
}

/// Checks that values written before a store is dropped are read after it is
/// opened again: `make` must open the same storage on every call.
pub fn run_reopen(make: impl Fn() -> Box<dyn StateStore>) {
    {
        let mut store = make();
        store
            .write(vec![put(b"k", b"v"), put(b"a/1", b"1")])
            .unwrap();
    }
    let store = make();
    assert_eq!(
        store.get(b"k").unwrap().as_deref(),
        Some(&b"v"[..]),
        "run_reopen: value lost on reopen"
    );
    assert_eq!(
        store.scan_prefix(b"a/").unwrap(),
        [(b"a/1".to_vec(), b"1".to_vec())],
        "run_reopen: scan after reopen"
    );
}

fn put(key: &[u8], value: &[u8]) -> WriteOp {
    WriteOp::Put {
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

fn get_missing_is_none(store: Box<dyn StateStore>) {
    assert_eq!(store.get(b"missing").unwrap(), None, "get_missing_is_none");
}

fn put_then_get(mut store: Box<dyn StateStore>) {
    store.write(vec![put(b"k", b"v1")]).unwrap();
    assert_eq!(
        store.get(b"k").unwrap().as_deref(),
        Some(&b"v1"[..]),
        "put_then_get"
    );
    store.write(vec![put(b"k", b"v2")]).unwrap();
    assert_eq!(
        store.get(b"k").unwrap().as_deref(),
        Some(&b"v2"[..]),
        "put_then_get: overwrite"
    );
}

fn delete_removes(mut store: Box<dyn StateStore>) {
    store.write(vec![put(b"k", b"v")]).unwrap();
    store
        .write(vec![WriteOp::Delete { key: b"k".to_vec() }])
        .unwrap();
    assert_eq!(store.get(b"k").unwrap(), None, "delete_removes");
    // Deleting a missing key is not an error.
    store
        .write(vec![WriteOp::Delete { key: b"k".to_vec() }])
        .unwrap();
}

fn batch_is_atomic(mut store: Box<dyn StateStore>) {
    store.write(vec![put(b"kept", b"old")]).unwrap();
    let batch = vec![
        put(b"a", b"1"),
        WriteOp::Delete {
            key: b"kept".to_vec(),
        },
        put(b"", b"empty key"),
    ];
    let err = store.write(batch);
    assert!(
        matches!(err, Err(StateError::EmptyKey)),
        "batch_is_atomic: empty key accepted: {err:?}"
    );
    assert_eq!(
        store.get(b"a").unwrap(),
        None,
        "batch_is_atomic: put visible"
    );
    assert_eq!(
        store.get(b"kept").unwrap().as_deref(),
        Some(&b"old"[..]),
        "batch_is_atomic: delete visible"
    );
}

fn scan_prefix_is_ordered_and_bounded(mut store: Box<dyn StateStore>) {
    store
        .write(vec![
            put(b"b/1", b"3"),
            put(b"a/2", b"2"),
            put(b"a/1", b"1"),
        ])
        .unwrap();
    assert_eq!(
        store.scan_prefix(b"a/").unwrap(),
        [
            (b"a/1".to_vec(), b"1".to_vec()),
            (b"a/2".to_vec(), b"2".to_vec())
        ],
        "scan_prefix_is_ordered_and_bounded"
    );
}

fn clear_empties(mut store: Box<dyn StateStore>) {
    store
        .write(vec![put(b"a/1", b"1"), put(b"b", b"2")])
        .unwrap();
    store.clear().unwrap();
    assert_eq!(store.get(b"b").unwrap(), None, "clear_empties");
    assert!(
        store.scan_prefix(b"").unwrap().is_empty(),
        "clear_empties: scan"
    );
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::{Entry, MemoryStore};

    /// A handle on a [`MemoryStore`] shared by every handle `make` returns,
    /// standing in for reopening a directory.
    struct Shared(Arc<Mutex<MemoryStore>>);

    impl StateStore for Shared {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            self.0.lock().unwrap().get(key)
        }
        fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
            self.0.lock().unwrap().write(batch)
        }
        fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
            self.0.lock().unwrap().scan_prefix(prefix)
        }
        fn clear(&mut self) -> Result<(), StateError> {
            self.0.lock().unwrap().clear()
        }
    }

    #[test]
    fn reopen_check_reads_back_from_shared_storage() {
        let shared = Arc::new(Mutex::new(MemoryStore::default()));
        run_reopen(|| Box::new(Shared(Arc::clone(&shared))));
    }

    #[test]
    #[should_panic(expected = "run_reopen")]
    fn reopen_check_fails_for_a_store_that_forgets() {
        run_reopen(|| Box::new(MemoryStore::default()));
    }
}
