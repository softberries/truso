//! An in-memory store: nothing survives the process.

use std::collections::BTreeMap;
use std::ops::Bound;

use crate::{Entry, StateError, StateStore, WriteOp};

/// A [`StateStore`] held in a sorted map in memory.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl StateStore for MemoryStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
        Ok(self.entries.get(key).cloned())
    }

    fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
        // Validate the whole batch first, so a failure leaves nothing applied.
        if batch.iter().any(|op| op.key().is_empty()) {
            return Err(StateError::EmptyKey);
        }
        for op in batch {
            match op {
                WriteOp::Put { key, value } => {
                    self.entries.insert(key, value);
                }
                WriteOp::Delete { key } => {
                    self.entries.remove(&key);
                }
            }
        }
        Ok(())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
        Ok(self
            .entries
            .range(prefix.to_vec()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn scan_range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<Entry>, StateError> {
        // `BTreeMap::range` panics on a start past the end.
        if start >= end {
            return Ok(Vec::new());
        }
        Ok(self
            .entries
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn in_memory(&self) -> bool {
        true
    }

    fn clear(&mut self) -> Result<(), StateError> {
        self.entries.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract;

    #[test]
    fn memory_store_is_in_memory() {
        assert!(MemoryStore::default().in_memory());
    }

    #[test]
    fn memory_passes_contract() {
        contract::run_all(|| Box::new(MemoryStore::default()));
    }
}
