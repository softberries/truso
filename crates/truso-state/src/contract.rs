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
    scan_range_is_ordered_bounded_and_limited(make());
    scan_range_pages_without_gaps_or_repeats(make());
    scan_range_sees_the_last_write(make());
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
    assert_eq!(
        store.scan_range(b"a/", b"a0", 10).unwrap(),
        [(b"a/1".to_vec(), b"1".to_vec())],
        "run_reopen: range scan after reopen"
    );
    assert!(
        !store.in_memory(),
        "run_reopen: a store that persists is not in memory"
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

/// The keys [`StateStore::scan_range`] returns.
fn keys_in(store: &dyn StateStore, start: &[u8], end: &[u8], limit: usize) -> Vec<Vec<u8>> {
    store
        .scan_range(start, end, limit)
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect()
}

fn scan_range_is_ordered_bounded_and_limited(mut store: Box<dyn StateStore>) {
    store
        .write(vec![
            put(b"b/1", b"5"),
            put(b"a/3", b"3"),
            put(b"a0", b"4"),
            put(b"a/1", b"1"),
            put(b"a/2", b"2"),
        ])
        .unwrap();
    let name = "scan_range_is_ordered_bounded_and_limited";
    assert_eq!(
        store.scan_range(b"a/", b"a0", 10).unwrap(),
        [
            (b"a/1".to_vec(), b"1".to_vec()),
            (b"a/2".to_vec(), b"2".to_vec()),
            (b"a/3".to_vec(), b"3".to_vec())
        ],
        "{name}: end is exclusive"
    );
    assert_eq!(
        keys_in(&*store, b"a/2", b"b0", 10),
        [&b"a/2"[..], b"a/3", b"a0", b"b/1"],
        "{name}: start is inclusive"
    );
    assert_eq!(
        keys_in(&*store, b"a/", b"a0", 2),
        [&b"a/1"[..], b"a/2"],
        "{name}: limit"
    );
    assert!(
        keys_in(&*store, b"a/", b"a0", 0).is_empty(),
        "{name}: limit 0"
    );
    assert!(
        keys_in(&*store, b"a/2", b"a/2", 10).is_empty(),
        "{name}: start == end"
    );
    assert!(
        keys_in(&*store, b"b", b"a", 10).is_empty(),
        "{name}: start > end"
    );
    assert_eq!(
        keys_in(&*store, b"", b"\xff", 10),
        [&b"a/1"[..], b"a/2", b"a/3", b"a0", b"b/1"],
        "{name}: empty start"
    );
    store
        .write(vec![put(&[0x80], b"high"), put(&[0x7f], b"low")])
        .unwrap();
    assert_eq!(
        keys_in(&*store, &[0x7f], b"\xff", 10),
        [[0x7f], [0x80]],
        "{name}: unsigned byte order"
    );
}

fn scan_range_pages_without_gaps_or_repeats(mut store: Box<dyn StateStore>) {
    let batch = (0..250)
        .map(|i| put(format!("k/{i:03}").as_bytes(), format!("{i}").as_bytes()))
        .collect();
    store.write(batch).unwrap();
    let mut start = b"k/".to_vec();
    let mut sizes = Vec::new();
    let mut paged = Vec::new();
    // A store that ignores `start` would never return an empty page.
    while sizes.len() < 5 {
        let page = store.scan_range(&start, b"k0", 100).unwrap();
        sizes.push(page.len());
        let Some((last, _)) = page.last() else {
            break;
        };
        start = last.clone();
        start.push(0);
        paged.extend(page);
    }
    assert_eq!(
        sizes,
        [100, 100, 50, 0],
        "scan_range_pages_without_gaps_or_repeats: page sizes"
    );
    assert_eq!(
        paged,
        store.scan_prefix(b"k/").unwrap(),
        "scan_range_pages_without_gaps_or_repeats"
    );
}

fn scan_range_sees_the_last_write(mut store: Box<dyn StateStore>) {
    store
        .write(vec![put(b"a", b"1"), put(b"b", b"2"), put(b"c", b"3")])
        .unwrap();
    store
        .write(vec![
            put(b"d", b"4"),
            put(b"b", b"new"),
            WriteOp::Delete { key: b"c".to_vec() },
        ])
        .unwrap();
    let scanned = store.scan_range(b"a", b"z", 10).unwrap();
    assert_eq!(
        scanned,
        [
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"new".to_vec()),
            (b"d".to_vec(), b"4".to_vec())
        ],
        "scan_range_sees_the_last_write"
    );
    for key in [&b"a"[..], b"b", b"c", b"d"] {
        let in_scan = scanned.iter().find(|(k, _)| k == key).map(|(_, v)| v);
        assert_eq!(
            store.get(key).unwrap().as_ref(),
            in_scan,
            "scan_range_sees_the_last_write: differs from get"
        );
    }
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
        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            limit: usize,
        ) -> Result<Vec<Entry>, StateError> {
            self.0.lock().unwrap().scan_range(start, end, limit)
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
