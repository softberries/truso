//! The agent types a node's agents send messages to: where a message's
//! target is stored.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use truso_storage::{Storage, StorageError};

/// The partition counts of the agent types messages are sent to, shared by
/// the runners of a node.
///
/// A count found is kept for the life of the node: the partition count of an
/// agent type cannot change. A missing type is not: it is looked up again at
/// the next message to it, since it may have been set up by then.
pub(crate) struct Targets {
    /// Where the agent types are set up.
    storage: Arc<dyn Storage>,
    /// The counts found so far, by agent type name.
    found: Mutex<HashMap<String, i32>>,
}

impl Targets {
    /// The agent types of `storage`, none looked up yet.
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Targets {
            storage,
            found: Mutex::default(),
        }
    }

    /// The partition count of `agent_type`; `None` if it is not set up. An
    /// error means it could not be read, and nothing is kept.
    pub async fn partitions(&self, agent_type: &str) -> Result<Option<i32>, StorageError> {
        let known = self.lock().get(agent_type).copied();
        if known.is_some() {
            return Ok(known);
        }
        let found = self.storage.find_partitions(agent_type).await?;
        if let Some(count) = found {
            self.lock().insert(agent_type.to_owned(), count);
        }
        Ok(found)
    }

    /// The counts found; the map is whole even if a holder panicked.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, i32>> {
        self.found.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TypesStorage;

    #[tokio::test]
    async fn found_count_is_cached() {
        let storage = Arc::new(TypesStorage::new(&[("ledger", 7), ("t", 4)]));
        let targets = Targets::new(storage.clone());
        for _ in 0..3 {
            assert_eq!(targets.partitions("ledger").await.unwrap(), Some(7));
        }
        assert_eq!(targets.partitions("t").await.unwrap(), Some(4));
        assert_eq!(storage.lookups(), ["ledger", "t"]);
    }

    #[tokio::test]
    async fn miss_is_looked_up_again() {
        let storage = Arc::new(TypesStorage::new(&[]));
        let targets = Targets::new(storage.clone());
        assert_eq!(targets.partitions("ledger").await.unwrap(), None);
        assert_eq!(targets.partitions("ledger").await.unwrap(), None);
        storage.set_up("ledger", 7);
        assert_eq!(targets.partitions("ledger").await.unwrap(), Some(7));
        assert_eq!(targets.partitions("ledger").await.unwrap(), Some(7));
        assert_eq!(storage.lookups().len(), 3);
    }

    #[tokio::test]
    async fn storage_error_is_returned_and_not_cached() {
        let storage = Arc::new(TypesStorage::new(&[("ledger", 7)]));
        let targets = Targets::new(storage.clone());
        storage.fail(true);
        assert!(matches!(
            targets.partitions("ledger").await,
            Err(StorageError::Fatal(_))
        ));
        storage.fail(false);
        assert_eq!(targets.partitions("ledger").await.unwrap(), Some(7));
        assert_eq!(storage.lookups().len(), 2);
    }
}
